//! The column-split, coder-reusing stripe check returns the same parts and
//! proofs as the one-shot codec check it replaced.

use std::{collections::BTreeMap, sync::Arc};

use proptest::prelude::*;

use super::{
    coder_holders, coder_work_bytes, coding_threads, column_ranges, decode_and_check_stripe,
    decode_and_check_stripe_in_columns, encode_body, CodecError, CoderPool, EncodedBody,
    COLUMN_ALIGN,
};
use crate::zakura::bpv1::{
    profile::{Coding, Profile},
    tree::{build_part_tree, build_stripe_verified_parts_with_leaves, VerifiedPart},
};

/// The stripe check before column splitting: one-shot `reed_solomon_simd`
/// decode and encode calls over whole parts.
fn reference_check(
    coding: &Coding,
    enc_id: &[u8; 32],
    stripe: u32,
    held: &[Option<VerifiedPart>],
) -> Result<Vec<VerifiedPart>, CodecError> {
    let k = coding.k as usize;
    let n = coding.n as usize;
    let part_len = coding.part_bytes as usize;
    if stripe >= coding.stripes || held.len() != n {
        return Err(CodecError::InvalidInput);
    }
    let zeros = vec![0u8; part_len];
    let is_padding = |slot: u32| {
        coding
            .wire_index(stripe, slot)
            .is_some_and(|index| coding.is_padding(index))
    };
    let mut anchor: Option<&VerifiedPart> = None;
    let mut originals: Vec<(usize, &[u8])> = Vec::with_capacity(k);
    let mut recoveries: Vec<(usize, &[u8])> = Vec::with_capacity(n - k);
    for (slot, part) in (0..).zip(held) {
        let Some(part) = part else {
            if is_padding(slot) {
                originals.push((slot as usize, &zeros));
            }
            continue;
        };
        if Some(part.index()) != coding.wire_index(stripe, slot) || part.payload().len() != part_len
        {
            return Err(CodecError::InvalidInput);
        }
        match anchor {
            Some(anchor) if anchor.stripe_root() != part.stripe_root() => {
                return Err(CodecError::CodewordCheckFailed);
            }
            Some(_) => {}
            None => anchor = Some(part),
        }
        let slot = slot as usize;
        if slot < k {
            originals.push((slot, part.payload()));
        } else {
            recoveries.push((slot - k, part.payload()));
        }
    }
    let have = originals.len() + recoveries.len();
    let Some(anchor) = anchor.filter(|_| have >= k) else {
        return Err(CodecError::NotEnoughParts { needed: k, have });
    };
    let mut restored = if originals.len() == k {
        BTreeMap::new()
    } else {
        let needed = k - originals.len();
        reed_solomon_simd::decode(
            k,
            n - k,
            originals.iter().copied(),
            recoveries.iter().take(needed).copied(),
        )?
    };
    let zero_part: Arc<[u8]> = Arc::from(zeros);
    let mut precomputed_leaves: Vec<Option<[u8; 32]>> = vec![None; n];
    let mut payloads = held[..k]
        .iter()
        .enumerate()
        .map(|(slot, part)| match part {
            Some(part) => {
                if part.encoding_id() == *enc_id {
                    precomputed_leaves[slot] = Some(part.leaf_hash());
                }
                Some(part.payload_arc())
            }
            None if is_padding(slot as u32) => Some(Arc::clone(&zero_part)),
            None => restored.remove(&slot).map(|mut payload| {
                let wire_len = coding
                    .wire_index(stripe, slot as u32)
                    .and_then(|index| coding.wire_len(index))
                    .expect("the stripe and slot are in range");
                payload[wire_len as usize..].fill(0);
                Arc::from(payload)
            }),
        })
        .collect::<Option<Vec<Arc<[u8]>>>>()
        .ok_or(CodecError::CodewordCheckFailed)?;
    let parity = reed_solomon_simd::encode(k, n - k, &payloads)?;
    for (offset, parity_bytes) in parity.into_iter().enumerate() {
        let slot = k + offset;
        if let Some(part) = held[slot].as_ref().filter(|part| {
            part.encoding_id() == *enc_id && part.payload() == parity_bytes.as_slice()
        }) {
            precomputed_leaves[slot] = Some(part.leaf_hash());
            payloads.push(part.payload_arc());
        } else {
            payloads.push(Arc::from(parity_bytes));
        }
    }
    build_stripe_verified_parts_with_leaves(
        coding,
        enc_id,
        stripe,
        anchor,
        payloads,
        &precomputed_leaves,
    )
    .map_err(|_| CodecError::CodewordCheckFailed)
}

/// Deterministic body bytes.
fn body(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(31) ^ (i >> 8)) & 0xff) as u8)
        .collect()
}

/// The parts of `stripe` with the source slots in `erased` and the padding
/// slots missing, and only as many parity parts as `erased` has entries.
fn held_without(encoded: &EncodedBody, stripe: u32, erased: &[usize]) -> Vec<Option<VerifiedPart>> {
    let coding = &encoded.coding;
    let k = coding.k as usize;
    let n = coding.n as usize;
    let base = stripe as usize * n;
    (0..n)
        .map(|slot| {
            let part = &encoded.parts[base + slot];
            let held = if slot < k {
                !erased.contains(&slot) && !coding.is_padding(part.index())
            } else {
                slot - k < erased.len()
            };
            held.then(|| part.clone())
        })
        .collect()
}

/// Checks that every column count, the default split, and the reference all
/// return `expected` for `held`.
fn assert_all_paths_match(
    encoded: &EncodedBody,
    enc_id: &[u8; 32],
    stripe: u32,
    held: &[Option<VerifiedPart>],
    expected: &Result<Vec<VerifiedPart>, CodecError>,
) -> Result<(), TestCaseError> {
    let coding = &encoded.coding;
    let coders = CoderPool::new(1, coding_threads());
    prop_assert_eq!(&reference_check(coding, enc_id, stripe, held), expected);
    prop_assert_eq!(
        &decode_and_check_stripe(coding, enc_id, stripe, held, &coders),
        expected
    );
    for columns in [1, 2, 3, 4, 8] {
        prop_assert_eq!(
            &decode_and_check_stripe_in_columns(coding, enc_id, stripe, held, columns, &coders),
            expected,
            "columns: {}",
            columns
        );
    }
    Ok(())
}

/// The 8 MB fleet geometry: two stripes of `k = 61, n = 82, S = 65,536`. The
/// last source slot of stripe 1 is padding, and the one before it is trimmed.
fn b6_8mb() -> EncodedBody {
    let profile = Profile {
        max_block_bytes: 8_000_000,
        ..Profile::W2
    };
    encode_body(&profile, &body(7_902_865), 31).expect("the body fits the 8 MB cap")
}

/// The 2 MB geometry: one stripe of `k = 64, n = 86, S = 30,528`.
fn b6_2mb() -> EncodedBody {
    encode_body(&Profile::W2, &body(1_950_000), 31).expect("the body fits the 2 MB cap")
}

#[test]
fn column_ranges_cover_the_part_on_block_boundaries() {
    for part_len in [2, 8, 62, 64, 66, 128, 4_104, 16_384, 30_528, 65_536] {
        for columns in 1..=9 {
            let ranges = column_ranges(part_len, columns);
            assert!(!ranges.is_empty() && ranges.len() <= columns);
            assert_eq!(ranges.first().map(|range| range.start), Some(0));
            assert_eq!(ranges.last().map(|range| range.end), Some(part_len));
            for pair in ranges.windows(2) {
                assert_eq!(pair[0].end, pair[1].start);
                assert_eq!(pair[1].start % COLUMN_ALIGN, 0);
            }
            assert!(ranges.iter().all(|range| !range.is_empty()));
        }
    }
}

/// A pool keeps no more idle coders than its stripe checks hold at once. A
/// column that codes while every kept coder is busy gets a new one, which
/// the pool drops after use.
#[test]
fn a_pool_keeps_at_most_its_holders() {
    let pool = CoderPool::new(1, 1);
    assert_eq!(coder_holders(1, 1), 1);
    pool.with_coders(|_| pool.with_coders(|_| ()));
    assert_eq!(pool.lock().len(), 1);
}

/// A pooled coder holds the work-buffer bytes the `Propagation` reserve
/// counts for it. A check that needs larger buffers rebuilds the coder at
/// their exact size, where a reset would grow them by up to twice.
#[test]
fn a_pooled_coder_holds_the_bytes_the_reserve_counts() {
    // Parts of 16,256 and then 16,320 bytes, which code whole on this thread.
    let profile = Profile {
        max_block_bytes: 64 * 16_320,
        ..Profile::W2
    };
    let stripes: Vec<_> = [64 * 16_256, 64 * 16_320]
        .into_iter()
        .map(|len| {
            let encoded = encode_body(&profile, &body(len), 2).expect("the body fits");
            let held = held_without(&encoded, 0, &[0, 1]);
            (encoded, held)
        })
        .collect();
    let check = |coders: &CoderPool, (encoded, held): &(EncodedBody, Vec<_>)| {
        decode_and_check_stripe(&encoded.coding, &encoded.encoding_id, 0, held, coders)
            .expect("the stripe checks");
    };
    // The first check builds the codec's static tables, which no coder holds.
    check(&CoderPool::new(1, 1), &stripes[1]);

    let coders = CoderPool::new(1, 1);
    let ((), allocations) =
        zakura_test::allocations::measure(|| stripes.iter().for_each(|s| check(&coders, s)));
    let counted = coder_work_bytes(&profile, 1);
    // 128 decoder and 64 encoder shards of 16,320 bytes.
    assert_eq!(counted, 192 * 16_320);
    // The rest is the pool's list and each coder's boxed engine.
    let held = allocations.retained_bytes as u64;
    assert!(
        (counted..counted + 4_096).contains(&held),
        "held {held} B, counted {counted} B"
    );
}

/// One stripe check codes one column per rayon thread, up to four, so the
/// holders stop growing at four threads.
#[test]
fn holders_grow_with_columns_up_to_four_threads() {
    let holders: Vec<usize> = [1, 2, 3, 4, 8, 32]
        .into_iter()
        .map(|threads| coder_holders(2, threads))
        .collect();
    if cfg!(zakura_sim) {
        assert_eq!(holders, [2; 6]);
    } else {
        assert_eq!(holders, [2, 4, 6, 8, 8, 8]);
    }
    assert_eq!(coder_holders(0, 8), coder_holders(1, 8));
}

/// At the fleet geometries, every split returns the encoder's own parts for
/// no, one, and the most erased source parts, including a stripe with a
/// padding part and a trimmed part.
#[test]
fn stripe_check_matches_the_encoder_at_fleet_geometries() {
    for encoded in [b6_2mb(), b6_8mb()] {
        let coding = encoded.coding;
        let enc_id = encoded.encoding_id;
        let k = coding.k as usize;
        let n = coding.n as usize;
        let parity = n - k;
        for stripe in 0..coding.stripes {
            let base = stripe as usize * n;
            let expected = Ok(encoded.parts[base..base + n].to_vec());
            let spread: Vec<usize> = (0..parity).map(|i| i * k / parity).collect();
            for erased in [vec![], vec![k / 2], spread] {
                let held = held_without(&encoded, stripe, &erased);
                assert_all_paths_match(&encoded, &enc_id, stripe, &held, &expected)
                    .unwrap_or_else(|error| panic!("stripe {stripe}, erased {erased:?}: {error}"));
            }
        }
    }
}

/// A proposer can commit to parts that are not a codeword. Every path
/// refuses such a stripe, whether the bad parity part feeds the decoder or
/// only the re-encode check.
#[test]
fn every_split_refuses_a_committed_non_codeword() {
    let honest = b6_2mb();
    let coding = honest.coding;
    let enc_id = honest.encoding_id;
    let k = coding.k as usize;
    for bad_slot in [k, k + 3] {
        let payloads = (0..)
            .zip(&honest.parts)
            .map(|(slot, part)| {
                let mut payload = part.payload().to_vec();
                if slot == bad_slot {
                    payload[COLUMN_ALIGN * 200 + 1] ^= 1;
                }
                Arc::from(payload)
            })
            .collect();
        let (part_root, parts) =
            build_part_tree(&coding, &enc_id, payloads).expect("the layout matches");
        let encoded = EncodedBody {
            coding,
            encoding_id: enc_id,
            part_root,
            parts,
        };
        let mut held = held_without(&encoded, 0, &[0, 1]);
        held[k + 3] = Some(encoded.parts[k + 3].clone());
        assert_all_paths_match(
            &encoded,
            &enc_id,
            0,
            &held,
            &Err(CodecError::CodewordCheckFailed),
        )
        .unwrap_or_else(|error| panic!("bad slot {bad_slot}: {error}"));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Any held subset of at least `k` parts gives the same result on every
    /// split as on the reference, across part sizes below and above the
    /// parallel threshold, with and without a sub-block tail.
    #[test]
    fn every_split_matches_the_reference(
        stripe_k in 1u32..=8,
        part_align in prop::sample::select(vec![8u32, 64]),
        body_len in 1usize..=160_000,
        seed in any::<u64>(),
        extra in 0usize..=8,
        wrong_enc_id in prop::bool::weighted(0.1),
    ) {
        let profile = Profile {
            s_min: 64,
            s_max: 65_536,
            part_align,
            stripe_k,
            max_stripes: 512,
            max_block_bytes: 1 << 30,
        };
        let encoded = encode_body(&profile, &body(body_len), 2).expect("the body fits");
        let coding = encoded.coding;
        let k = coding.k as usize;
        let n = coding.n as usize;
        let mut enc_id = encoded.encoding_id;
        if wrong_enc_id {
            enc_id[31] ^= 1;
        }
        for stripe in 0..coding.stripes {
            let base = stripe as usize * n;
            let mut slots: Vec<usize> = (0..n).collect();
            let mut s = seed.wrapping_add(u64::from(stripe));
            for i in (1..n).rev() {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                slots.swap(i, (s >> 33) as usize % (i + 1));
            }
            let mut held: Vec<Option<VerifiedPart>> = vec![None; n];
            for &slot in slots.iter().take((k + extra).min(n)) {
                held[slot] = Some(encoded.parts[base + slot].clone());
            }
            let expected = reference_check(&coding, &enc_id, stripe, &held);
            if !wrong_enc_id {
                prop_assert_eq!(&expected, &Ok(encoded.parts[base..base + n].to_vec()));
            }
            assert_all_paths_match(&encoded, &enc_id, stripe, &held, &expected)?;
        }
    }
}

#[test]
fn stripe_coefficients_match_default_decoder() {
    use super::{stripe_coefficients, STRIPE_TERMS};
    use reed_solomon_simd::engine::{DefaultEngine, Engine, GF_MODULUS, GF_ORDER};
    let mut seed = 131u32;
    for trial in 0..256 {
        let mut mask = [0u16; GF_ORDER];
        for (slot, x) in mask[..STRIPE_TERMS].iter_mut().enumerate() {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            *x = u16::from(match trial {
                0 => false,
                1 => true,
                2..=97 => slot == trial - 2,
                _ => seed % 3 == 0,
            });
        }
        let mut expected = mask;
        DefaultEngine::eval_poly(&mut expected, STRIPE_TERMS);
        stripe_coefficients(&mut mask);
        for i in 0..STRIPE_TERMS {
            assert_eq!(
                mask[i],
                expected[i] % GF_MODULUS,
                "mask {trial} position {i}"
            );
        }
    }
}

#[test]
fn w2_recovery_checks_all_parity_and_the_trimmed_source() {
    let profile = Profile {
        max_block_bytes: 4_194_304,
        ..Profile::W2
    };
    // Leave an incomplete 64-byte word at the end of the last source.
    let mut bytes = body(4_194_304 - 17);
    for (slot, chunk) in bytes.chunks_mut(65_536).enumerate() {
        chunk[slot * 293] ^= (1 + slot) as u8;
    }
    let block = encode_body(&profile, &bytes, 512).unwrap();
    let coding = block.coding;
    let id = block.encoding_id;
    assert_eq!((coding.k, coding.n, coding.part_bytes), (64, 86, 65_536));
    let pool = CoderPool::new(1, 1);
    let check = |held: &[Option<VerifiedPart>]| {
        decode_and_check_stripe_in_columns(&coding, &id, 0, held, 32, &pool)
    };
    for count in (0..=11).chain([22, 1]) {
        let mut held = held_without(&block, 0, &[]);
        for i in 0..count {
            held[(63 + i * 17) % 64] = None;
            let slot = 64 + (21 + i * 7) % 22;
            held[slot] = Some(block.parts[slot].clone());
        }
        let output = check(&held).unwrap();
        assert!(output == block.parts, "missing {count}");
        assert!(output == reference_check(&coding, &id, 0, &held).unwrap());
        let slot = held.iter().position(Option::is_some).unwrap();
        held[slot] = None;
        assert!(matches!(
            check(&held),
            Err(CodecError::NotEnoughParts { .. })
        ));
    }

    // The first parity slot feeds recovery. The last slot checks surplus parity.
    for bad_slot in [64, 85] {
        let mut payloads: Vec<_> = block.parts.iter().map(VerifiedPart::payload_arc).collect();
        Arc::make_mut(&mut payloads[bad_slot])[65_535] ^= 1;
        let (_, parts) = build_part_tree(&coding, &id, payloads).unwrap();
        let mut held: Vec<_> = parts.into_iter().map(Some).collect();
        held[63] = None;
        assert!(matches!(check(&held), Err(CodecError::CodewordCheckFailed)));
    }
}

#[test]
#[ignore = "requires a 256 MB build and a receiver's per-stripe arrival masks"]
fn w2_replay_held_slots() {
    use std::{env, fs, time::Instant};
    let masks = fs::read_to_string(env::var("STRIPE_MASKS").unwrap()).unwrap();
    let block = encode_body(&Profile::W2, &body(255_991_610), 32_040).unwrap();
    assert_eq!(block.coding.stripes, 62);
    let mut seen = [false; 62];
    let mut requests = Vec::new();
    for line in masks.lines() {
        let mut fields = line.split_whitespace().map(|v| v.parse::<usize>().unwrap());
        let stripe = fields.next().unwrap();
        assert!(!std::mem::replace(&mut seen[stripe], true));
        let mut held = vec![None; 86];
        for slot in fields {
            assert!(held[slot]
                .replace(block.parts[stripe * 86 + slot].clone())
                .is_none());
        }
        assert_eq!(
            held.iter().flatten().count(),
            if stripe == 61 { 3 } else { 64 }
        );
        requests.push((stripe, held));
    }
    assert!(seen.iter().all(|&v| v));
    let pool = CoderPool::new(1, 1);
    for pass in 0..4 {
        let mut micros = 0;
        for (stripe, held) in &requests {
            let start = Instant::now();
            let output = decode_and_check_stripe(
                &block.coding,
                &block.encoding_id,
                *stripe as u32,
                held,
                &pool,
            )
            .unwrap();
            micros += start.elapsed().as_micros();
            assert!(
                output == block.parts[stripe * 86..stripe * 86 + 86],
                "stripe {stripe}"
            );
        }
        eprintln!("pass={pass} stripes=62 check_us={micros}");
    }
}

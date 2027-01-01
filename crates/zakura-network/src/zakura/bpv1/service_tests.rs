//! Stack-5 (`bpv1-io`) service, wire-trace, resource-envelope, and real-stream
//! conformance tests (level-8 and level-10).

use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use zakura_chain::{
    block::{self, Header, Height},
    serialization::ZcashSerialize,
    transaction::Transaction,
};
use zakura_header_chain::{
    ChainScore, EngineMode, EngineSnapshot, Frontier, FrontierSet, HeaderGeneration, StateVersion,
    SuffixWork, VerifiedGeneration,
};
use zakura_node_services::{block_memory::OwnedBlock, body_claims::SharedBodyClaims};
use zakura_quic::NodeId;
use zakura_rt::{
    collections::HashMap,
    sync::{watch, CancellationToken},
    time::Instant,
};

use super::{
    blocks::{BlockPhase, HeaderAdmissionResult, VerifierVerdict, WorkId, RECONSTRUCTION_DEADLINE},
    config::HavePacing,
    ports::{BlockVerifierPort, HeaderAdmissionPort, PortFuture},
    profile::Profile,
    service::{Bpv1Handle, Bpv1Ports},
    test_support::{
        block_of, build_v6_coinbase, build_v6_tx, committed_coinbase, connect, connect_pair,
        node_id, pair, ports, regtest_nu7, regtest_nu7_at, solved_block, start, wait_until,
        ScriptedVerifier,
    },
    wire::{PartForm, BPV1_CONTROL_KIND, BPV1_DATA_KIND, PROPAGATION_DEPTH, ZAKURA_CAP_BPV1},
};
use crate::{
    config::Config,
    zakura::{
        node_envelope::NodeEnvelope,
        transport::{framed_channel, Peer, Service, ServiceRegistry},
        ServicePeerDirection, ZakuraLocalLimits, ZakuraPeerId,
    },
};

/// A durable header-chain snapshot with the given best header and verified tip.
fn engine_snapshot(header_best: Frontier, verified_best: Frontier) -> EngineSnapshot {
    EngineSnapshot {
        mode: EngineMode::Integrated,
        state_version: StateVersion::default(),
        header_generation: HeaderGeneration::new(0),
        verified_generation: VerifiedGeneration::new(0),
        frontiers: FrontierSet {
            finalized: verified_best,
            header_best,
            verified_best,
        },
        header_best_score: ChainScore::new(SuffixWork::zero(), header_best.hash),
        oldest_retained_height: verified_best.height,
        alarms: Default::default(),
    }
}

/// COMPAT-9: BPv1 stream version 3 rides capability bit 15. A `v1.9.0` peer
/// offers only the retired bit 12, which selects no BPv1 stream.
#[tokio::test]
async fn bpv1_streams_need_the_stream_version_3_bit() {
    let shutdown = CancellationToken::new();
    let ports = ports(
        10,
        ScriptedVerifier::new(VerifierVerdict::Valid),
        SharedBodyClaims::new(),
    );
    let (svc, _handle) = start(Profile::TINY, regtest_nu7(), node_id(70), ports, &shutdown);
    let registry = ServiceRegistry::new(vec![svc as Arc<dyn Service>]).unwrap();
    assert_eq!(ZAKURA_CAP_BPV1, 1 << 15);
    assert!(registry
        .persistent_streams_for_negotiated((1 << 12) | (1 << 13))
        .is_empty());
    let streams = registry.persistent_streams_for_negotiated(ZAKURA_CAP_BPV1 | (1 << 12));
    assert_eq!(streams.len(), 2);
    assert!(streams
        .iter()
        .all(|s| s.version == 3 && s.capability == ZAKURA_CAP_BPV1));
    shutdown.cancel();
}

/// Negotiation selects one set of streams, even when peers share several layouts.
#[tokio::test]
async fn parity_negotiates_the_newest_shared_layout() {
    use super::{
        overlap::Overlap,
        service::Bpv1Service,
        test_support::{propagation_pool, startup},
        wire::{ZAKURA_CAP_BPV1_PARITY, ZAKURA_CAP_BPV1_SECTIONS, ZAKURA_CAP_BPV1_SPLIT},
        ZakuraBpv1Config,
    };

    let shutdown = CancellationToken::new();
    let ports = ports(
        10,
        ScriptedVerifier::new(VerifierVerdict::Valid),
        SharedBodyClaims::new(),
    );
    let trial = Overlap {
        split_entries: 1024,
        parity: true,
        ..Overlap::default()
    };
    let (svc, _handle) = Bpv1Service::start_with(
        startup(Profile::TINY, regtest_nu7(), node_id(70), ports, &shutdown),
        propagation_pool(&ZakuraBpv1Config::default(), Profile::TINY),
        &trial,
        None,
    );
    let registry = ServiceRegistry::new(vec![svc as Arc<dyn Service>]).unwrap();
    let split = ZAKURA_CAP_BPV1 | ZAKURA_CAP_BPV1_SPLIT;
    let all = split | ZAKURA_CAP_BPV1_SECTIONS;
    assert_eq!(registry.supported_capabilities(), all);
    for (mask, version) in [
        (ZAKURA_CAP_BPV1, 3),
        (split, 4),
        (split | ZAKURA_CAP_BPV1_PARITY, 4),
        (all, 6),
        (ZAKURA_CAP_BPV1_SECTIONS, 6),
    ] {
        let streams = registry.persistent_streams_for_negotiated(mask);
        assert_eq!(streams.len(), if version == 6 { 3 } else { 2 });
        if version == 6 {
            assert_eq!(streams[2].kind, super::wire::BPV1_METADATA_KIND);
        }
        assert_eq!(streams[0].kind, BPV1_CONTROL_KIND);
        assert_eq!(streams[1].kind, BPV1_DATA_KIND);
        assert!(streams.iter().all(|s| s.version == version));
    }
    shutdown.cancel();
}

/// Sessions are granted first come, first served, so a cap below the admitted
/// connections would let idle peers hold every slot (F-979). By default BPv1
/// sets no cap of its own, and the memory budget funds each session's base.
#[test]
fn default_session_cap_covers_every_admitted_connection() {
    let cfg = Config::default();
    let limits = ZakuraLocalLimits::from_config(&cfg);
    assert_eq!(cfg.zakura.bpv1.max_sessions, None);
    assert!(cfg
        .zakura
        .bpv1
        .admits_session(limits.total_connections() - 1));
}

#[test]
fn nearby_backup_pull_rtt_defaults_to_25_ms_and_is_at_most_50_ms() {
    let mut bpv1 = Config::default().zakura.bpv1;
    assert_eq!(bpv1.nearby_backup_pull_rtt_ms, 25);
    let block = bpv1.block_config(Profile::W2, HavePacing::default());
    assert_eq!(block.nearby_backup_pull_rtt, Duration::from_millis(25));
    for (ms, ok) in [(0, true), (25, true), (50, true), (51, false)] {
        bpv1.nearby_backup_pull_rtt_ms = ms;
        assert_eq!(bpv1.validate().is_ok(), ok, "{ms}");
    }
}

#[test]
fn pipeline_pulls_is_on_by_default_and_reaches_the_block_config() {
    let mut bpv1 = Config::default().zakura.bpv1;
    assert!(bpv1.pipeline_pulls);
    let block = bpv1.block_config(Profile::W2, HavePacing::default());
    assert!(block.pipeline_pulls);
    bpv1.pipeline_pulls = false;
    assert!(bpv1.validate().is_ok());
    let block = bpv1.block_config(Profile::W2, HavePacing::default());
    assert!(!block.pipeline_pulls);
}

#[test]
fn pipeline_plans_before_the_pulled_parts_proof_finishes() {
    use super::{
        blocks::BlockInput,
        peer_tests::{pull, tiny, tiny_part_prefix, tiny_session, verify_token},
        service::pipeline_next_want,
    };
    let now = Instant::now();
    let id = block::Hash([3; 32]);
    let mut peer = tiny_session(id, now);
    peer.step(now, pull(id, 0, &[0, 1], now));
    let token = verify_token(&peer.step(now, tiny_part_prefix(id, 0))).unwrap();
    let cfg = Config::default().zakura.bpv1;
    let owed = peer.outstanding_bytes();
    let plan = |cfg, bdp| pipeline_next_want(cfg, &peer, token, &tiny(), || bdp, Vec::new);
    assert!(plan(&cfg, owed).is_none());
    assert!(
        matches!(plan(&cfg, owed + 1), Some(BlockInput::PlanPulls { peer, block_id, stripe: 0, .. }) if peer == node_id(2) && block_id == id)
    );
    let mut disabled = cfg.clone();
    disabled.pipeline_pulls = false;
    assert!(plan(&disabled, owed + 1).is_none());
}

/// An old config that sets the previous values still parses.
#[test]
fn holder_policy_defaults_to_spread_with_four_decode_workers() {
    use super::config::{HolderPolicy, ZakuraBpv1Config, DEFAULT_DECODE_CONCURRENCY};
    let bpv1 = Config::default().zakura.bpv1;
    assert_eq!(bpv1.holder_policy, HolderPolicy::Spread);
    assert_eq!(bpv1.decode_concurrency, 4);
    assert_eq!(DEFAULT_DECODE_CONCURRENCY, 4);
    let old: ZakuraBpv1Config = toml::from_str(
        "holder_policy = \"legacy\"\n\
         nearby_backup_pull_rtt_ms = 0\n\
         pipeline_pulls = false\n\
         decode_concurrency = 2\n",
    )
    .unwrap();
    assert_eq!(old.holder_policy, HolderPolicy::Legacy);
    assert!(old.validate().is_ok());
}

#[test]
fn max_degraded_holder_ppm_parses_and_stays_in_bounds() {
    use super::config::ZakuraBpv1Config;
    let default: ZakuraBpv1Config = toml::from_str("").unwrap();
    assert_eq!(default.max_degraded_holder_ppm, 200_000);
    for ppm in [0, 250_000, 1_000_000, 1_000_001] {
        let cfg: ZakuraBpv1Config =
            toml::from_str(&format!("max_degraded_holder_ppm = {ppm}")).unwrap();
        assert_eq!(cfg.max_degraded_holder_ppm, ppm);
        assert_eq!(cfg.validate().is_ok(), ppm <= 1_000_000);
    }
}

#[test]
fn config_default_is_on_and_disabled_adds_zero_envelope_bytes() {
    let mut cfg = Config::default();
    assert!(cfg.zakura.bpv1.enabled, "BPv1 is on by default");
    assert!(cfg.zakura.bpv1.validate().is_ok());
    cfg.zakura.bpv1.enabled = false;
    // Hold max_connections fixed under a generous peer memory budget so both
    // envelopes compare the exact same connection count.
    cfg.zakura.max_connections = Some(8);

    let limits = ZakuraLocalLimits::from_config(&cfg);
    let env_disabled =
        NodeEnvelope::for_memory_plan(&cfg, &limits, &[], 0).expect("disabled envelope");
    assert!(env_disabled.quic_bytes > 0);

    let mut cfg_enabled = cfg.clone();
    cfg_enabled.zakura.bpv1.enabled = true;
    let limits_enabled = ZakuraLocalLimits::from_config(&cfg_enabled);
    assert_eq!(
        limits.total_connections(),
        limits_enabled.total_connections()
    );
    let env_enabled = NodeEnvelope::for_memory_plan(&cfg_enabled, &limits_enabled, &[], 0)
        .expect("enabled envelope");

    // Each stream's writer holds one encoded frame outside its output gate.
    // The node funds it before a peer picks one of the versions.
    let held = [
        &super::wire::BPV1_STREAMS,
        &super::wire::BPV1_SPLIT_STREAMS,
        &super::wire::BPV1_PARITY_STREAMS,
    ]
    .map(|streams| streams.iter().map(|s| u64::from(s.frame_cap)).sum::<u64>());
    assert_eq!(
        Some(&super::config::BPV1_SESSION_HELD_OUTPUT_BYTES),
        held.iter().max(),
    );
    let expected_delta = u128::from(limits_enabled.total_connections() as u64)
        * u128::from(super::config::BPV1_SESSION_HELD_OUTPUT_BYTES);
    assert_eq!(
        env_enabled.serve_output_bytes - env_disabled.serve_output_bytes,
        expected_delta,
        "enabled BPv1 registers its exact dedicated held-output budget (dual-6)"
    );
    assert!(
        env_enabled.quic_bytes > env_disabled.quic_bytes,
        "enabled BPv1 registers its two persistent stream kinds in reactor_shares"
    );

    // The memory plan's session base `b_bpv1` covers the held output the
    // envelope registers per session and both output gates.
    let base = super::memory::SessionBase::new(&cfg_enabled.zakura.bpv1);
    let held_per_session = (env_enabled.serve_output_bytes - env_disabled.serve_output_bytes)
        / u128::from(limits_enabled.total_connections() as u64);
    let gates = super::wire::BPV1_CONTROL_BUDGET.output + super::wire::BPV1_DATA_BUDGET.output;
    assert!(
        u128::from(base.session) >= held_per_session + u128::from(gates),
        "a session's base funds its held output and both output gates"
    );
}

#[test]
fn config_max_sessions_is_an_optional_cap_and_early_records_scale_by_session() {
    let config = super::config::ZakuraBpv1Config::default();
    // `max_sessions` is unset by default, so memory decides the session
    // count. A set value is a reactor cap, and zero is invalid.
    assert_eq!(config.max_sessions, None);
    assert!(config.admits_session(10_000));
    let mut capped = config.clone();
    capped.max_sessions = Some(2);
    assert!(capped.admits_session(1) && !capped.admits_session(2));
    capped.max_sessions = Some(0);
    assert!(capped.validate().is_err());

    assert_eq!(
        config.early_node_bytes_cap(3),
        3 * u64::try_from(config.early_peer_bytes_cap).expect("the default cap fits in u64"),
        "the node's early-record cap is sessions × early_peer_bytes_cap"
    );
}

#[test]
fn sampled_part_hash_is_deterministic_and_picks_about_one_in_sixteen() {
    use super::pull_trace::is_sampled_part;

    let block_id = block::Hash([0x33; 32]);
    let sampled: usize = (0..1024u32)
        .filter(|&i| is_sampled_part(&block_id, i))
        .count();
    assert!(
        (30..=110).contains(&sampled),
        "expected ~64 sampled parts out of 1024, got {sampled}"
    );
    assert_eq!(is_sampled_part(&block_id, 7), is_sampled_part(&block_id, 7));
}

#[tokio::test]
async fn bpv1_proposer_hook_handles_post_nu7_pre_nu7_reuse_and_pool_coinbase() {
    use zakura_node_services::bpv1_proposer::Bpv1ProposerHook;

    let network = regtest_nu7_at(10);
    let shutdown = CancellationToken::new();
    let (id_a, id_b) = (node_id(51), node_id(52));
    let tiny = |id| {
        start(
            Profile::TINY,
            network.clone(),
            id,
            Bpv1Ports::default(),
            &shutdown,
        )
    };
    let ((svc_a, handle_a), (svc_b, _handle_b)) = (tiny(id_a), tiny(id_b));
    connect(&svc_a, id_a, &svc_b, id_b, &shutdown);

    let lcr = [0x44; 32];
    let tx1 = build_v6_tx(Height(12), 1);
    let tx1_bytes = tx1.zcash_serialize_to_vec().unwrap();

    // 1. Pre-NU7 height (height 5 < nu7 activation 10) gets no commitment (decision-9).
    assert!(
        handle_a
            .prepare_template_commitment(lcr, Height(5), &[tx1.unmined_id()], &tx1_bytes)
            .is_none(),
        "pre-NU7 template must not receive a BPv1 commitment"
    );

    // 2. Post-NU7 height produces a 35-byte `BP || 0x01 || C` null-data payload.
    let payload1 = handle_a
        .prepare_template_commitment(lcr, Height(12), &[tx1.unmined_id()], &tx1_bytes)
        .expect("post-NU7 template with live peer gets commitment");
    assert_eq!(&payload1[..3], b"BP\x01");

    // 3. Second call with same body (header-only template refresh) succeeds via opt-8 reuse.
    let payload2 = handle_a
        .prepare_template_commitment(lcr, Height(12), &[tx1.unmined_id()], &tx1_bytes)
        .expect("header-only refresh reuses encoding");
    assert_eq!(&payload2[..3], b"BP\x01");

    // 4. Pool-built coinbase without a BPv1 commitment falls back to existing relay.
    let pool_cb = build_v6_coinbase(Height(12), &[0x51], 1_000_000, vec![], &[]);
    let pool_block = Arc::new(block_of(
        lcr,
        vec![Arc::new(pool_cb), Arc::new(tx1.clone())],
    ));
    assert!(
        !Bpv1ProposerHook::publish_solved_block(&handle_a, pool_block, Height(12)),
        "pool-built coinbase without commitment must fall back to existing relay"
    );

    // 5. Solved block carrying the committed OP_RETURN BP 01 C output publishes via BPv1!
    let mut full_script = vec![0x6a, 0x23];
    full_script.extend_from_slice(&payload2);
    let cb = committed_coinbase(Height(12), &full_script);
    let solved = Arc::new(block_of(lcr, vec![Arc::new(cb), Arc::new(tx1)]));
    assert!(
        Bpv1ProposerHook::publish_solved_block(&handle_a, solved, Height(12)),
        "committed post-NU7 block must publish via BPv1ProposerHook"
    );

    // A template registered under another transaction's ID has paths that miss
    // the solved header, so publication hashes the supplied server bytes.
    let tx9 = build_v6_tx(Height(12), 9);
    let tx9_bytes = tx9.zcash_serialize_to_vec().unwrap();
    let wrong_id = build_v6_tx(Height(12), 10).unmined_id();
    let payload = handle_a
        .prepare_template_commitment(lcr, Height(12), &[wrong_id], &tx9_bytes)
        .expect("post-NU7 template with live peer gets commitment");
    let cb = committed_coinbase(Height(12), &[&[0x6a, 0x23][..], &payload].concat());
    let prepared = Arc::new(block_of(lcr, vec![Arc::new(cb), Arc::new(tx9)]));
    let bytes = prepared.transactions.zcash_serialize_to_vec().unwrap();
    let mut changed = bytes.clone();
    *changed.last_mut().unwrap() ^= 1;
    // Server bytes that miss the block key no prepared body, so publication
    // hashes the block's own body, which the commitment encodes.
    assert!(handle_a.publish_prepared_server_block(prepared.clone(), Height(12), &changed));
    assert!(handle_a.publish_prepared_server_block(prepared, Height(12), &bytes));

    shutdown.cancel();
}

/// A solve of a prepared template takes its coinbase Merkle paths and body
/// identity from the template, so publication hashes none of the block's
/// transactions after the coinbase. Paths that miss the solved header fall
/// back to hashing the block.
#[tokio::test]
async fn solve_reuses_template_paths_and_hashes_the_block_when_they_miss() {
    let network = regtest_nu7_at(10);
    let shutdown = CancellationToken::new();
    let (id_a, id_b) = (node_id(55), node_id(56));
    let tiny = |id| {
        start(
            Profile::TINY,
            network.clone(),
            id,
            Bpv1Ports::default(),
            &shutdown,
        )
    };
    let ((svc_a, handle_a), (svc_b, _handle_b)) = (tiny(id_a), tiny(id_b));
    connect(&svc_a, id_a, &svc_b, id_b, &shutdown);

    let (lcr, height) = ([0x44; 32], Height(12));
    let prepare = |after_coinbase: &[_], body: &Transaction| {
        let body = body.zcash_serialize_to_vec().unwrap();
        let payload = handle_a
            .prepare_commitment(lcr, height, after_coinbase, &body, &[])
            .expect("post-NU7 template with live peer gets commitment");
        Arc::new(committed_coinbase(height, &payload.script))
    };

    // The header commits to the template's transaction, but the block carries
    // another one, whose hash no prepared body has. Consensus rejects such a
    // block before it publishes, so only this test hands one to BPv1.
    let tx = build_v6_tx(height, 1);
    let coinbase = prepare(&[tx.unmined_id()], &tx);
    let mut solved = block_of(lcr, vec![coinbase, Arc::new(tx)]);
    solved.transactions[1] = Arc::new(build_v6_tx(height, 2));
    assert!(
        handle_a.publish_solved_block(&solved, height.0),
        "the template's paths publish without hashing the block's transactions"
    );

    // IDs that are not the body's give paths that miss the header.
    let tx = build_v6_tx(height, 3);
    let coinbase = prepare(&[build_v6_tx(height, 4).unmined_id()], &tx);
    let solved = block_of(lcr, vec![coinbase, Arc::new(tx)]);
    assert!(
        handle_a.publish_solved_block(&solved, height.0),
        "a solve whose template paths miss its header hashes the block instead"
    );

    shutdown.cancel();
}

/// F-880: a long poll's precompute asks for the empty body's payload before
/// the new tip is known. The answer matches the payload a registered empty
/// template gets, and it retains nothing, so every issued template still
/// publishes.
#[tokio::test]
async fn empty_template_commitment_matches_and_keeps_issued_templates() {
    use super::proposer::MAX_PREPARED_ENCODINGS;
    use zakura_node_services::bpv1_proposer::Bpv1ProposerHook;

    let network = regtest_nu7_at(10);
    let shutdown = CancellationToken::new();
    let (id_a, id_b) = (node_id(53), node_id(54));
    let tiny = |id| {
        start(
            Profile::TINY,
            network.clone(),
            id,
            Bpv1Ports::default(),
            &shutdown,
        )
    };
    let ((svc_a, handle_a), (svc_b, _handle_b)) = (tiny(id_a), tiny(id_b));
    connect(&svc_a, id_a, &svc_b, id_b, &shutdown);

    assert_eq!(
        handle_a.empty_template_commitment(Height(5)),
        None,
        "pre-NU7"
    );

    // Issue as many templates as the proposer retains encodings for.
    let lcr = [0x44; 32];
    let issued: Vec<_> = (1..=MAX_PREPARED_ENCODINGS)
        .map(|tag| {
            let tx = build_v6_tx(Height(12), u8::try_from(tag).unwrap());
            let tx_bytes = tx.zcash_serialize_to_vec().unwrap();
            let payload = handle_a
                .prepare_template_commitment(lcr, Height(12), &[tx.unmined_id()], &tx_bytes)
                .expect("post-NU7 template with live peer gets commitment");
            (tx, payload)
        })
        .collect();

    let precomputed = handle_a
        .empty_template_commitment(Height(12))
        .expect("post-NU7 with a live peer");

    // The oldest issued template still publishes.
    let (tx, payload) = issued[0].clone();
    let script = [&[0x6a, 0x23][..], &payload].concat();
    let cb = committed_coinbase(Height(12), &script);
    let solved = Arc::new(block_of(lcr, vec![Arc::new(cb), Arc::new(tx)]));
    assert!(
        Bpv1ProposerHook::publish_solved_block(&handle_a, solved, Height(12)),
        "the precompute must not evict an issued template"
    );

    // A registered empty template on another parent gets the same payload.
    assert_eq!(
        handle_a.prepare_template_commitment([0x5a; 32], Height(12), &[], &[]),
        Some(precomputed)
    );

    shutdown.cancel();
}

/// A miner can solve a template many refreshes old. When the proposer has
/// evicted that template's encoding, a solve of a commitment this node issued
/// encodes the block's own body again and publishes, whether or not server
/// template bytes came with it. Every solve that BPv1 leaves to existing relay
/// returns why.
#[tokio::test]
async fn evicted_prepared_template_reencodes_on_demand_and_never_silently_aborts() {
    use super::proposer::{Bpv1PublishSkip, MAX_PREPARED_ENCODINGS};
    use zakura_node_services::bpv1_proposer::Bpv1ProposerHook;

    let network = regtest_nu7_at(10);
    let shutdown = CancellationToken::new();
    let (id_a, id_b) = (node_id(57), node_id(58));
    let tiny = |id| {
        start(
            Profile::TINY,
            network.clone(),
            id,
            Bpv1Ports::default(),
            &shutdown,
        )
    };
    let ((svc_a, handle_a), (svc_b, handle_b)) = (tiny(id_a), tiny(id_b));
    connect(&svc_a, id_a, &svc_b, id_b, &shutdown);

    let (lcr, height) = ([0x44; 32], Height(12));
    let issue = |handle: &Bpv1Handle, tag: u8| {
        let tx = build_v6_tx(height, tag);
        let tx_bytes = tx.zcash_serialize_to_vec().unwrap();
        let payload = handle
            .prepare_template_commitment(lcr, height, &[tx.unmined_id()], &tx_bytes)
            .expect("post-NU7 template with live peer gets commitment");
        (tx, payload)
    };
    let solve = |tx: Transaction, payload: &[u8]| {
        let script = [&[0x6a, 0x23][..], payload].concat();
        let cb = committed_coinbase(height, &script);
        block_of(lcr, vec![Arc::new(cb), Arc::new(tx)])
    };
    // The hook returns only whether BPv1 published; this also says why not.
    let publish = |solved: &block::Block, server_transactions: Option<&[u8]>| {
        handle_a.publish_solved_block_with_transactions(solved, height.0, server_transactions)
    };

    // Four more bodies than the proposer keeps evict the first four
    // encodings. Each restore below evicts the oldest prepared encoding, which
    // is never one of those four.
    let issued: Vec<_> = (1..=MAX_PREPARED_ENCODINGS + 4)
        .map(|tag| issue(&handle_a, u8::try_from(tag).unwrap()))
        .collect();
    let (tx, payload) = issued[0].clone();
    assert_eq!(
        publish(&solve(tx, &payload), None),
        Ok(()),
        "an evicted template encodes again and publishes"
    );

    // A compact solve brings its server template's bytes.
    let (tx, payload) = issued[1].clone();
    let solved = solve(tx, &payload);
    let server_bytes = solved.transactions.zcash_serialize_to_vec().unwrap();
    assert_eq!(publish(&solved, Some(&server_bytes)), Ok(()));

    // Server bytes that miss the block do not key the encoding: the block's
    // own body does, and it encodes to the coinbase's commitment.
    let (tx, payload) = issued[2].clone();
    let solved = solve(tx, &payload);
    let mut changed = solved.transactions.zcash_serialize_to_vec().unwrap();
    *changed.last_mut().unwrap() ^= 1;
    assert_eq!(publish(&solved, Some(&changed)), Ok(()));

    // A body other than the one the commitment encodes does not publish.
    let (_, payload) = issued[3].clone();
    assert_eq!(
        publish(&solve(build_v6_tx(height, 0x70), &payload), None),
        Err(Bpv1PublishSkip::CommitmentMismatch)
    );

    // Another node's commitment is not this node's to publish.
    let (tx, payload) = issue(&handle_b, 0x71);
    assert_eq!(
        publish(&solve(tx, &payload), None),
        Err(Bpv1PublishSkip::NotPrepared)
    );

    // A coinbase with no commitment goes to existing relay.
    let pool_cb = build_v6_coinbase(height, &[0x51], 1_000_000, vec![], &[]);
    let pool_block = block_of(
        lcr,
        vec![Arc::new(pool_cb), Arc::new(build_v6_tx(height, 0x72))],
    );
    assert_eq!(
        publish(&pool_block, None),
        Err(Bpv1PublishSkip::NoCommitment)
    );

    shutdown.cancel();
}

/// A restore that the `Propagation` pool can't fund skips BPv1 as a local
/// limit. It leases nothing, and no lease resize is refused, which tests turn
/// into a panic. Once the pool has room, the same solve restores and
/// publishes.
#[tokio::test]
async fn an_unfunded_restore_skips_bpv1_and_leases_nothing() {
    use super::{
        proposer::{Bpv1PublishSkip, MAX_PREPARED_ENCODINGS},
        service::Bpv1Service,
        test_support::{propagation_pool, startup},
    };
    use crate::zakura::memory::Consumer;
    use zakura_node_services::bpv1_proposer::Bpv1ProposerHook;

    let network = regtest_nu7_at(10);
    let shutdown = CancellationToken::new();
    let (id_a, id_b) = (node_id(59), node_id(60));
    let pool = propagation_pool(&Default::default(), Profile::TINY);
    let tiny = |id, pool| {
        Bpv1Service::start(
            startup(
                Profile::TINY,
                network.clone(),
                id,
                Bpv1Ports::default(),
                &shutdown,
            ),
            pool,
        )
    };
    let (svc_a, handle_a) = tiny(id_a, pool.clone());
    let (svc_b, _handle_b) = tiny(id_b, propagation_pool(&Default::default(), Profile::TINY));
    connect(&svc_a, id_a, &svc_b, id_b, &shutdown);

    let (lcr, height) = ([0x45; 32], Height(12));
    let (tx, payload) = {
        let tx = build_v6_tx(height, 1);
        let tx_bytes = tx.zcash_serialize_to_vec().unwrap();
        let payload = handle_a
            .prepare_template_commitment(lcr, height, &[tx.unmined_id()], &tx_bytes)
            .expect("post-NU7 template with live peer gets commitment");
        (tx, payload)
    };
    // Later templates evict the first one's encoding.
    for tag in 2..=MAX_PREPARED_ENCODINGS + 1 {
        let tx = build_v6_tx(height, u8::try_from(tag).unwrap());
        let tx_bytes = tx.zcash_serialize_to_vec().unwrap();
        handle_a
            .prepare_template_commitment(lcr, height, &[tx.unmined_id()], &tx_bytes)
            .expect("post-NU7 template with live peer gets commitment");
    }
    let script = [&[0x6a, 0x23][..], &payload[..]].concat();
    let solved = block_of(
        lcr,
        vec![Arc::new(committed_coinbase(height, &script)), Arc::new(tx)],
    );

    let full = pool
        .try_acquire(
            Consumer::Propagation,
            None,
            pool.available_for(Consumer::Propagation),
        )
        .expect("the reserve has room for what it doesn't hold");
    let leased = pool.consumer_leased(Consumer::Propagation);
    assert_eq!(
        handle_a.publish_solved_block_with_transactions(&solved, height.0, None),
        Err(Bpv1PublishSkip::EncodeFailed)
    );
    assert_eq!(pool.consumer_leased(Consumer::Propagation), leased);

    drop(full);
    assert_eq!(
        handle_a.publish_solved_block_with_transactions(&solved, height.0, None),
        Ok(())
    );

    shutdown.cancel();
}

#[tokio::test]
async fn bpv1_62_replaced_session_exit_keeps_the_replacement_and_shutdown_drains() {
    let (id_a, id_b) = (node_id(61), node_id(62));
    let shutdown = CancellationToken::new();
    let tiny = |id| {
        start(
            Profile::TINY,
            regtest_nu7(),
            id,
            Bpv1Ports::default(),
            &shutdown,
        )
    };
    let ((svc_a, handle_a), (svc_b, handle_b)) = (tiny(id_a), tiny(id_b));

    // Connect a session, then replace it with one for the same peer NodeId.
    // Old session exit must NOT clobber the replacement session.
    let old_cancel_a = CancellationToken::new();
    let old_cancel_b = CancellationToken::new();
    connect_pair(
        &svc_a,
        id_a,
        &svc_b,
        id_b,
        old_cancel_a.clone(),
        old_cancel_b.clone(),
        None,
    );
    assert_eq!(handle_a.live_sessions(), 1);

    let new_cancel_a = CancellationToken::new();
    let new_cancel_b = CancellationToken::new();
    connect_pair(
        &svc_a,
        id_a,
        &svc_b,
        id_b,
        new_cancel_a.clone(),
        new_cancel_b.clone(),
        None,
    );
    // Cancel old session explicitly and let it finish teardown.
    old_cancel_a.cancel();
    old_cancel_b.cancel();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        handle_a.live_sessions(),
        1,
        "the old session's exit keeps the replacement session"
    );
    assert_eq!(handle_b.live_sessions(), 1);

    // A peer that never reads its data channel still shuts down cleanly.
    let id_stalled = node_id(63);
    let (_ctrl_tx_in, ctrl_rx_in) = framed_channel(1);
    let (ctrl_tx_out, _ctrl_rx_out) = framed_channel(1);
    let (_data_tx_in, data_rx_in) = framed_channel(1);
    let (data_tx_out, _data_rx_out_unpolled) = framed_channel(1);
    let mut stalled_streams = HashMap::new();
    stalled_streams.insert(BPV1_CONTROL_KIND, (ctrl_rx_in, ctrl_tx_out));
    stalled_streams.insert(BPV1_DATA_KIND, (data_rx_in, data_tx_out));
    let stalled_cancel = CancellationToken::new();
    svc_a.add_peer(Peer::new_with_conn_id_and_direction(
        99,
        ZakuraPeerId::from_node_id(id_stalled),
        None,
        ZAKURA_CAP_BPV1,
        ServicePeerDirection::Outbound,
        stalled_streams,
        stalled_cancel.clone(),
    ));
    assert_eq!(handle_a.live_sessions(), 2);

    shutdown.cancel();
}

/// Two services, A proposing to B, where B's verifier returns `verdict` and
/// B follows the committed snapshots the returned sender publishes.
fn proposer_and_follower(
    verdict: VerifierVerdict,
    shutdown: &CancellationToken,
) -> (
    Bpv1Handle,
    Bpv1Handle,
    watch::Sender<Option<EngineSnapshot>>,
) {
    let (snapshots_b, committed_snapshots) = watch::channel(None);
    let valid = ScriptedVerifier::new(VerifierVerdict::Valid);
    let ports_b = Bpv1Ports {
        committed_snapshots,
        ..ports(10, ScriptedVerifier::new(verdict), SharedBodyClaims::new())
    };
    let (handle_a, handle_b) = pair(
        Profile::TINY,
        ports(10, valid, SharedBodyClaims::new()),
        ports_b,
        shutdown,
    );
    (handle_a, handle_b, snapshots_b)
}

/// A committed tip past the propagation window retires a
/// done block, releases its parts (bpv1-52), and refuses later metadata for a
/// block below the window (bpv1-7).
#[tokio::test]
async fn fix2_committed_tip_retires_done_blocks_and_refuses_old_metadata() {
    let shutdown = CancellationToken::new();
    let (handle_a, handle_b, snapshots_b) =
        proposer_and_follower(VerifierVerdict::Valid, &shutdown);

    let done = solved_block(&handle_a, Height(10), 9);
    assert!(handle_a.publish_solved_block(&done, 10));
    wait_until("B commits the block", || {
        handle_b.block_phase(&done.hash()) == Some(BlockPhase::Done)
    })
    .await;
    assert!(
        handle_b.retained_part_bytes() > 0,
        "a done block keeps its parts charged until it retires"
    );

    let tip = Frontier::new(Height(100), block::Hash([0x64; 32]));
    snapshots_b.send_replace(Some(engine_snapshot(tip, tip)));
    wait_until("retirement frees the parts", || {
        handle_b.retained_part_bytes() == 0
    })
    .await;

    let old = solved_block(&handle_a, Height(10), 10);
    assert!(handle_a.publish_solved_block(&old, 10));
    assert!(
        handle_a.block_phase(&old.hash()).is_some(),
        "A published it"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        handle_b.block_phase(&old.hash()),
        None,
        "B refused metadata below its window"
    );
    shutdown.cancel();
}

/// bpv1-45: when the local commit of a published block fails, the proposer
/// retires it, and a session that connects afterwards hears only of blocks
/// still in flight.
#[tokio::test]
async fn bpv1_45_a_failed_local_commit_keeps_the_block_from_later_sessions() {
    let shutdown = CancellationToken::new();
    let (id_a, id_b, id_c) = (node_id(1), node_id(2), node_id(3));
    let valid = || {
        ports(
            10,
            ScriptedVerifier::new(VerifierVerdict::Valid),
            SharedBodyClaims::new(),
        )
    };
    let (svc_a, handle_a) = start(Profile::TINY, regtest_nu7(), id_a, valid(), &shutdown);
    let (svc_b, _handle_b) = start(Profile::TINY, regtest_nu7(), id_b, valid(), &shutdown);
    connect(&svc_a, id_a, &svc_b, id_b, &shutdown);

    let failed = solved_block(&handle_a, Height(10), 11);
    let kept = solved_block(&handle_a, Height(10), 12);
    assert!(handle_a.publish_solved_block(&failed, 10));
    assert!(handle_a.publish_solved_block(&kept, 10));
    handle_a.retire_failed_block(failed.hash());
    assert_eq!(
        handle_a.block_phase(&failed.hash()),
        Some(BlockPhase::Retired)
    );

    let (svc_c, handle_c) = start(Profile::TINY, regtest_nu7(), id_c, valid(), &shutdown);
    connect(&svc_a, id_a, &svc_c, id_c, &shutdown);
    wait_until("C commits the block still in flight", || {
        handle_c.block_phase(&kept.hash()) == Some(BlockPhase::Done)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        handle_c.block_phase(&failed.hash()),
        None,
        "the retired block is not replayed to a later session"
    );
    shutdown.cancel();
}

/// When native block sync commits a block that fell back,
/// the committed snapshot ends its fallback and frees its parts without an
/// eviction.
#[tokio::test]
async fn fix4_committed_snapshot_ends_a_fallback_block() {
    let shutdown = CancellationToken::new();
    let (handle_a, handle_b, snapshots_b) =
        proposer_and_follower(VerifierVerdict::LocalCapacity, &shutdown);
    // With its parent committed, a retryable verdict falls back (bpv1-84).
    let parent = Frontier::new(Height(9), block::Hash([0x09; 32]));
    snapshots_b.send_replace(Some(engine_snapshot(parent, parent)));

    let fallen = solved_block(&handle_a, Height(10), 11);
    assert!(handle_a.publish_solved_block(&fallen, 10));
    wait_until("B falls back", || {
        handle_b.block_phase(&fallen.hash()) == Some(BlockPhase::Fallback)
    })
    .await;

    let committed = Frontier::new(Height(10), fallen.hash());
    snapshots_b.send_replace(Some(engine_snapshot(committed, committed)));
    wait_until("the commit retires the fallback", || {
        handle_b.block_phase(&fallen.hash()) == Some(BlockPhase::Retired)
    })
    .await;
    assert_eq!(handle_b.retained_part_bytes(), 0);
    shutdown.cancel();
}

/// Header admission that reports every header's parent missing until the
/// test admits the parent.
struct ParentGatedHeaderAdmission {
    parent_admitted: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
}

impl HeaderAdmissionPort for ParentGatedHeaderAdmission {
    fn admit(
        &self,
        header: Arc<Header>,
        _source_peer: NodeId,
        _session_gen: u64,
        _work_id: WorkId,
    ) -> PortFuture<'_, HeaderAdmissionResult> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        let result = if self.parent_admitted.load(Ordering::Acquire) {
            HeaderAdmissionResult::Admitted {
                height: 10,
                parent_hash: header.previous_block_hash,
            }
        } else {
            HeaderAdmissionResult::MissingParent {
                parent_hash: header.previous_block_hash,
            }
        };
        Box::pin(async move { result })
    }
}

/// Metadata that arrives before its parent header waits, and the
/// committed snapshot that admits the parent wakes it, so the block assembles
/// instead of falling back.
#[tokio::test]
async fn fix3_parent_admitted_through_snapshots_wakes_pending_child() {
    let shutdown = CancellationToken::new();
    let parent_admitted = Arc::new(AtomicBool::new(false));
    let admissions = Arc::new(AtomicUsize::new(0));
    let (snapshots_b, committed_snapshots) = watch::channel(None);
    let verifier_b = ScriptedVerifier::new(VerifierVerdict::Valid);
    let ports_b = Bpv1Ports {
        pool: None,
        header_admission: Arc::new(ParentGatedHeaderAdmission {
            parent_admitted: parent_admitted.clone(),
            calls: admissions.clone(),
        }),
        committed_snapshots,
        ..ports(10, verifier_b.clone(), SharedBodyClaims::new())
    };
    let valid = ScriptedVerifier::new(VerifierVerdict::Valid);
    let (handle_a, handle_b) = pair(
        Profile::TINY,
        ports(10, valid, SharedBodyClaims::new()),
        ports_b,
        &shutdown,
    );

    let height = Height(10);
    let solved = solved_block(&handle_a, height, 13);
    let parent = solved.header.previous_block_hash;
    let child = solved.hash();
    assert!(handle_a.publish_solved_block(&solved, height.0));

    // B parks the metadata: its parent header is missing.
    wait_until("B submits the header for admission", || {
        admissions.load(Ordering::Acquire) > 0
    })
    .await;
    assert_eq!(admissions.load(Ordering::Acquire), 1);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        handle_b.block_phase(&child),
        None,
        "child waits for its parent"
    );

    // Headerchain commits the parent as its best header.
    parent_admitted.store(true, Ordering::Release);
    let verified = Frontier::new(Height(8), block::Hash([0x08; 32]));
    snapshots_b.send_replace(Some(engine_snapshot(
        Frontier::new(Height(9), parent),
        verified,
    )));
    wait_until("B commits the child", || {
        handle_b.block_phase(&child) == Some(BlockPhase::Done)
    })
    .await;
    assert_eq!(
        verifier_b.seen(),
        vec![child],
        "B assembled the child itself"
    );

    shutdown.cancel();
}

/// A verifier that answers a block only once the committed verified tip reaches
/// `parent`, as the router waits for a missing parent. It records each
/// submission.
#[derive(Clone)]
struct ParentWaitingVerifier {
    snapshots: watch::Receiver<Option<EngineSnapshot>>,
    parent: u32,
    seen: Arc<std::sync::Mutex<Vec<block::Hash>>>,
}

impl ParentWaitingVerifier {
    fn seen(&self) -> Vec<block::Hash> {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl BlockVerifierPort for ParentWaitingVerifier {
    fn submit(&self, block: OwnedBlock, _work_id: WorkId) -> PortFuture<'_, VerifierVerdict> {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(block.hash());
        let mut snapshots = self.snapshots.clone();
        let parent = self.parent;
        Box::pin(async move {
            let committed = async {
                while !snapshots
                    .borrow_and_update()
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.frontiers.verified_best.height.0 >= parent)
                {
                    if snapshots.changed().await.is_err() {
                        return false;
                    }
                }
                true
            };
            match tokio::time::timeout(Duration::from_secs(10), committed).await {
                Ok(true) => VerifierVerdict::Valid,
                Ok(false) | Err(_) => VerifierVerdict::LocalCapacity,
            }
        })
    }
}

/// Header admission that admits every header at one height and counts its
/// calls.
struct CountingHeaderAdmission {
    height: u32,
    calls: Arc<AtomicUsize>,
}

impl HeaderAdmissionPort for CountingHeaderAdmission {
    fn admit(
        &self,
        header: Arc<Header>,
        _source_peer: NodeId,
        _session_gen: u64,
        _work_id: WorkId,
    ) -> PortFuture<'_, HeaderAdmissionResult> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        let result = HeaderAdmissionResult::Admitted {
            height: self.height,
            parent_hash: header.previous_block_hash,
        };
        Box::pin(async move { result })
    }
}

/// The catch-up handoff (bpv1-76, bpv1-44, bpv1-82): while B's verified tip is
/// more than `PROPAGATION_DEPTH` below a tip block, B leaves the block to block
/// sync. Once block sync brings the verified tip close, B admits the next tip
/// block and submits it once. The body claim covers the verifier's wait for the
/// parent, and the block commits when the parent does.
#[tokio::test]
async fn bpv1_82_a_caught_up_node_verifies_the_next_tip_block_once() {
    let shutdown = CancellationToken::new();
    let height = 40;
    let header_best = Frontier::new(Height(height - 1), block::Hash([0x27; 32]));
    let verified_at = |h: u32| Frontier::new(Height(h), block::Hash([0x28; 32]));
    let far_behind = verified_at(height - PROPAGATION_DEPTH - 14);
    let (snapshots_b, committed_snapshots) =
        watch::channel(Some(engine_snapshot(header_best, far_behind)));
    let verifier_b = ParentWaitingVerifier {
        snapshots: committed_snapshots.clone(),
        parent: height - 1,
        seen: Arc::default(),
    };
    let claims_b = SharedBodyClaims::new();
    let admissions = Arc::new(AtomicUsize::new(0));
    let ports_b = Bpv1Ports {
        header_admission: Arc::new(CountingHeaderAdmission {
            height,
            calls: admissions.clone(),
        }),
        committed_snapshots,
        ..ports(height, verifier_b.clone(), claims_b.clone())
    };
    let valid = ScriptedVerifier::new(VerifierVerdict::Valid);
    let (handle_a, handle_b) = pair(
        Profile::TINY,
        ports(height, valid, SharedBodyClaims::new()),
        ports_b,
        &shutdown,
    );

    let early = solved_block(&handle_a, Height(height), 21);
    assert!(handle_a.publish_solved_block(&early, height));
    // B claims the body before it asks headerchain, and releases the claim
    // once the answer puts the block outside its window.
    wait_until("B asks headerchain about the early block", || {
        admissions.load(Ordering::Acquire) > 0
    })
    .await;
    wait_until("B leaves the early block to block sync", || {
        !claims_b.is_claimed(early.hash(), Instant::now())
    })
    .await;
    assert_eq!(
        handle_b.block_phase(&early.hash()),
        None,
        "block sync's block"
    );

    // Block sync brings the verified tip within the window, short of the parent.
    snapshots_b.send_replace(Some(engine_snapshot(header_best, verified_at(height - 10))));
    let next = solved_block(&handle_a, Height(height), 22);
    assert!(handle_a.publish_solved_block(&next, height));
    wait_until("B submits the block", || !verifier_b.seen().is_empty()).await;
    assert_eq!(
        handle_b.block_phase(&next.hash()),
        Some(BlockPhase::Verifying)
    );
    assert!(
        claims_b
            .next_expiry()
            .is_some_and(|expiry| expiry > Instant::now() + RECONSTRUCTION_DEADLINE),
        "the claim covers verification"
    );

    snapshots_b.send_replace(Some(engine_snapshot(header_best, verified_at(height - 1))));
    wait_until("B commits the block", || {
        handle_b.block_phase(&next.hash()) == Some(BlockPhase::Done)
    })
    .await;
    assert_eq!(verifier_b.seen(), vec![next.hash()], "one submission");
    shutdown.cancel();
}

/// The driver turns each committed frontier change into the
/// matching `BlockTable` inputs, and an unchanged frontier into none.
#[test]
fn frontier_inputs_follow_committed_frontier_changes() {
    use super::{blocks::BlockInput, service::frontier_inputs};

    let header = Frontier::new(Height(20), block::Hash([0x20; 32]));
    let verified = Frontier::new(Height(18), block::Hash([0x18; 32]));
    let first = engine_snapshot(header, verified).frontiers;
    let summary = |inputs: Vec<BlockInput>| {
        inputs
            .into_iter()
            .map(|input| match input {
                BlockInput::TipHeight { height, .. } => format!("tip {height}"),
                BlockInput::FallbackDone { block_id } => format!("done {}", block_id.0[0]),
                BlockInput::ParentAdmitted { hash, height } => {
                    format!("parent {} {height}", hash.0[0])
                }
                other => panic!("unexpected input {other:?}"),
            })
            .collect::<Vec<_>>()
    };

    assert_eq!(
        summary(frontier_inputs(None, first)),
        ["tip 18", "done 24", "parent 32 20"]
    );
    assert!(frontier_inputs(Some(first), first).is_empty());

    let next_header = Frontier::new(Height(21), block::Hash([0x21; 32]));
    let only_header = engine_snapshot(next_header, verified).frontiers;
    assert_eq!(
        summary(frontier_inputs(Some(first), only_header)),
        ["parent 33 21"]
    );

    let next_verified = Frontier::new(Height(19), block::Hash([0x19; 32]));
    let only_verified = engine_snapshot(next_header, next_verified).frontiers;
    assert_eq!(
        summary(frontier_inputs(Some(only_header), only_verified)),
        ["tip 19", "done 25"]
    );
}

/// A peer that reads slowly leaves the data stream's backlog in the
/// writer's queue, where a `StripeDone` can still cancel it. Only the frame
/// in flight and the transport queue's declared depth leave the queue.
#[tokio::test]
async fn a_stalled_data_stream_keeps_its_backlog_cancellable() {
    use super::{
        codec::encode_body,
        service::DataWriter,
        wire::{DataQueueItem, BPV1_STREAMS},
    };
    let depth = BPV1_STREAMS[1]
        .queue_depths
        .expect("the data stream declares its depths")
        .outbound;
    let parts_queued = depth + 8;
    let (send, _recv) = framed_channel(depth);
    let mut writer = DataWriter::new(send);
    let block_id = block::Hash([4; 32]);
    let parts = encode_body(&Profile::TINY, &[5u8; 96], 2)
        .expect("TINY body encodes")
        .parts;
    for part in parts.iter().cycle().take(parts_queued) {
        writer.push(DataQueueItem::Part {
            block_id,
            stripe: 0,
            part: part.clone(),
            form: PartForm::Proven,
        });
    }
    // The writer hands frames on until the reader's queue is full.
    while writer.is_writing()
        && tokio::time::timeout(Duration::from_millis(50), writer.written())
            .await
            .is_ok()
    {
        writer.start();
    }
    // `depth` frames wait in the transport queue and one in flight.
    assert_eq!(
        writer.queue.cancel_stripe(block_id, 0),
        parts_queued - depth - 1
    );
}

#[tokio::test]
async fn data_writer_delays_but_never_drops_behind_a_slow_reader() {
    use super::{
        codec::encode_body,
        service::{DataWriter, Written},
        wire::{message_type, DataQueueItem, WantEndReason},
    };

    // A one-frame channel stands in for a peer that stops reading.
    let (send, mut recv) = framed_channel(1);
    let mut writer = DataWriter::new(send);
    let block_id = block::Hash([3; 32]);
    let parts = encode_body(&Profile::TINY, &[5u8; 96], 2)
        .expect("TINY body encodes")
        .parts;
    for part in parts.iter().take(3) {
        writer.push(DataQueueItem::Part {
            block_id,
            stripe: 0,
            part: part.clone(),
            form: PartForm::Proven,
        });
    }
    writer.push(DataQueueItem::Have {
        block_id,
        flags: super::wire::HaveFlags::Plain,
        form: super::wire::HaveForm::List,
        indices: vec![0, 1, 2],
    });
    writer.push(DataQueueItem::WantEnd {
        want_id: 1,
        sent: 3,
        reason: WantEndReason::Served,
        form: PartForm::Proven,
    });

    // The first part fills the channel; the second waits for the reader.
    assert!(matches!(writer.written().await, Some(Written::Part { .. })));
    writer.start();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), writer.written())
            .await
            .is_err(),
        "a full output path makes the writer wait"
    );
    assert_eq!(writer.queue.len(), 3, "the waiting items stay queued");

    let reader = tokio::spawn(async move {
        let mut types = Vec::new();
        while types.len() < 5 {
            let frame = recv.recv().await.expect("the writer sends five frames");
            types.push(frame.message_type);
        }
        types
    });
    while writer.is_writing() {
        writer
            .written()
            .await
            .expect("the reader keeps the stream open");
        writer.start();
    }
    assert_eq!(
        reader.await.expect("the reader finishes"),
        vec![
            message_type::PART,
            message_type::PART,
            message_type::PART,
            message_type::HAVE,
            message_type::WANT_END,
        ],
        "every frame arrives, in order, with the Have and WantEnd behind the parts"
    );
}

/// C03. Only the proposer applies the transaction cutoff.
#[test]
fn compact_proposal_respects_the_transaction_limit() {
    use super::compact::Compact;

    let limit = super::compact::MAX_AFTER_COINBASE;
    if limit > 1024 {
        for bytes in [32_000_000, 64_000_000, 128_000_000, 256_000_000] {
            if bytes > zakura_chain::block::MAX_BLOCK_BYTES {
                continue;
            }
            let count = (bytes / 7990) as u32;
            let coding = Profile::W2.derive_coding(bytes, count + 1).unwrap();
            assert!(Compact::should_propose(&coding));
            assert!(Compact::size(&coding).unwrap() <= super::compact::MAX_BYTES);
        }
    }
    for (after_coinbase, eligible) in [(limit, true), (limit + 1, false)] {
        let coding = Profile::W2
            .derive_coding(1_500_000, after_coinbase + 1)
            .unwrap();
        assert!(Compact::size(&coding).is_some());
        assert_eq!(Compact::should_propose(&coding), eligible);
    }
}

/// C03, C04, C16. A format switch only affects new templates. A receiver
/// without a pool verifies the compact proposal from the ordinary seed.
#[tokio::test]
async fn compact_proposal_survives_eviction_and_a_switch_to_ordinary_templates() {
    use zakura_node_services::bpv1_proposer::Bpv1ProposerHook;

    let shutdown = CancellationToken::new();
    let verifier = ScriptedVerifier::new(VerifierVerdict::Valid);
    let (a, proposer) = start(
        Profile::W2,
        regtest_nu7(),
        node_id(1),
        Bpv1Ports::default(),
        &shutdown,
    );
    let (b, receiver) = start(
        Profile::W2,
        regtest_nu7(),
        node_id(2),
        ports(1, verifier.clone(), SharedBodyClaims::new()),
        &shutdown,
    );
    connect(&a, node_id(1), &b, node_id(2), &shutdown);
    let height = Height(1);
    let tx = Arc::new(build_v6_tx(height, 1));
    let tx2 = Arc::new(build_v6_tx(height, 2));
    let mut body = tx.zcash_serialize_to_vec().unwrap();
    tx2.zcash_serialize(&mut body).unwrap();
    let prepare = |root| {
        proposer
            .prepare_template_with_lengths(
                root,
                height,
                &[tx.unmined_id(), tx2.unmined_id()],
                &[80, 80],
                &body,
            )
            .unwrap()
    };
    proposer.set_compact_proposals(true);
    let payload = prepare([1; 32]);
    assert_eq!(&payload[..3], b"BP\x02");
    assert_eq!(payload, prepare([2; 32]));
    proposer.set_compact_proposals(false);
    // Evict the compact encoding, then cache the same body in ordinary mode.
    for tag in 0..super::proposer::MAX_PREPARED_ENCODINGS {
        let other = build_v6_tx(height, u8::try_from(tag + 3).unwrap());
        proposer
            .prepare_template_commitment(
                [1; 32],
                height,
                &[other.unmined_id()],
                &other.zcash_serialize_to_vec().unwrap(),
            )
            .unwrap();
    }
    assert_eq!(&prepare([1; 32])[..3], b"BP\x01");
    let script = [&[0x6a, 0x23][..], &payload].concat();
    let cb = Arc::new(committed_coinbase(height, &script));
    let changed = block_of([1; 32], vec![cb.clone(), tx2.clone(), tx.clone()]);
    assert!(!proposer.publish_solved_block(&changed, height.0));
    let solved = block_of([1; 32], vec![cb, tx, tx2]);
    receiver.set_compact_reuse(true);
    assert!(proposer.publish_solved_block(&solved, height.0));
    wait_until("the cold peer verifies the compact block", || {
        !verifier.seen().is_empty()
    })
    .await;
    assert_eq!(verifier.seen(), [solved.hash()]);
    shutdown.cancel();
}

/// Plan 15 Fix 3.3: a `Want` reply queued behind a holder push goes first.
#[tokio::test]
async fn a_reply_overtakes_a_holder_push_without_waves() {
    use super::{
        codec::encode_body,
        service::{DataWriter, Written},
        wire::{DataQueueItem, HaveFlags, HaveForm, WantEndReason},
    };
    use crate::zakura::transport::worker_framed_channel;

    let (sender, mut receiver) = worker_framed_channel(8);
    let mut writer = DataWriter::new(sender);
    let body = encode_body(&Profile::TINY, &[0x2a; 128], 2).unwrap();
    let block_id = zakura_chain::block::Hash([0x36; 32]);
    let push = |index: usize| DataQueueItem::FlaggedPart {
        block_id,
        stripe: 0,
        part: body.parts[index].clone(),
        flags: HaveFlags::Push,
        form: HaveForm::List,
        holder_push: true,
    };
    // The first push starts writing; the second waits behind it with a reply.
    writer.push(push(0));
    writer.push(push(1));
    writer.push(DataQueueItem::WantEnd {
        want_id: 7,
        sent: 0,
        reason: WantEndReason::Served,
        form: PartForm::Proven,
    });
    tokio::spawn(async move {
        while let Some(queued) = receiver.recv().await {
            queued
                .write_with(|_| async { Ok::<_, ()>(()) })
                .await
                .unwrap();
        }
    });
    let mut order = Vec::new();
    for _ in 0..3 {
        order.push(match writer.written().await {
            Some(Written::FlaggedPart { .. }) => "push",
            Some(Written::WantEnd { .. }) => "reply",
            other => panic!("unexpected write {other:?}"),
        });
        writer.start();
    }
    assert_eq!(order, ["push", "reply", "push"]);
}

#[tokio::test]
async fn cancelling_a_queued_push_removes_its_flag() {
    use super::{
        codec::encode_body,
        service::{DataWriter, Written},
        wire::{message_type, Bpv1Message, DataQueueItem, HaveFlags, HaveForm, WantEndReason},
    };
    use crate::zakura::wire_codec::decode_frame;

    let (send, mut recv) = framed_channel(1);
    let mut writer = DataWriter::new(send);
    let block_id = block::Hash([4; 32]);
    let encoded = encode_body(&Profile::TINY, &[5u8; 256], 2).unwrap();
    let n = encoded.coding.n;
    writer.push(DataQueueItem::WantEnd {
        want_id: 1,
        sent: 0,
        reason: WantEndReason::Served,
        form: PartForm::Proven,
    });
    for index in [0, 1, n, n + 1] {
        writer.push(DataQueueItem::FlaggedPart {
            block_id,
            stripe: index / n,
            part: encoded.parts[index as usize].clone(),
            flags: HaveFlags::Push,
            form: HaveForm::List,
            holder_push: true,
        });
    }
    assert_eq!(writer.queue.cancel_push(block_id, 1), 1);
    assert_eq!(writer.queue.cancel_stripe(block_id, 1), 2);
    assert_eq!(writer.queue.len(), 1);

    assert!(matches!(
        writer.written().await,
        Some(Written::WantEnd { .. })
    ));
    writer.start();
    let reader = tokio::spawn(async move {
        assert_eq!(
            recv.recv().await.unwrap().message_type,
            message_type::WANT_END
        );
        let flag = recv.recv().await.unwrap();
        assert!(matches!(decode_frame::<Bpv1Message>(&flag).unwrap(),
            Bpv1Message::Have { block_id: named, flags: HaveFlags::Push, indices, .. }
                if named == block_id && indices == vec![0]));
        let part = recv.recv().await.unwrap();
        assert_eq!(part.message_type, message_type::PART);
        assert_eq!(&part.payload[32..36], &0u32.to_le_bytes());
    });
    assert!(matches!(
        writer.written().await,
        Some(Written::FlaggedPart { index: 0, .. })
    ));
    writer.start();
    assert!(!writer.is_writing());
    reader.await.unwrap();
}

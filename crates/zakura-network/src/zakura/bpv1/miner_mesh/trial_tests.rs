use super::super::super::{
    compact,
    split::{HintMode, Manifest},
    split_tests::{body, Table},
    test_support::{make_envelope, node_id, regtest_nu7},
    BlockConfig, Profile,
};
use super::super::{c3::split_proposal, tests::proposal};
use super::*;

const RTT: Duration = Duration::from_millis(70);
type Work = (Key, CommitmentFields, MetaEnvelope);

fn slot(key: Key) -> Slot {
    Slot {
        gateway: node_id(8),
        proposer: key.proposer,
    }
}

fn configured() -> Trial {
    let max = (size_of::<Candidate>() + MAX_BYTES + MAX_MANIFEST_BYTES) as u64
        + PartTree::max_bytes(&NODE_PROFILE.max_coding());
    Trial {
        enabled: true,
        funded: MAX_PREFERRED_GATEWAYS,
        cache_limit: max * MAX_PREFERRED_GATEWAYS as u64,
        ..Default::default()
    }
}

fn offer(trial: &mut Trial, work: &Work, now: Duration) -> Option<Ticket> {
    let slot = slot(work.0);
    let offer = trial.send(slot, work.0, work.1.clone(), now, MAX_OFFER)?;
    let ticket = offer.ticket;
    let accepted = trial.deliver(slot, &regtest_nu7(), work.0.parent, offer);
    trial.reply(slot, ticket, accepted);
    accepted.then_some(ticket)
}

fn solve(trial: &mut Trial, work: &Work) -> Result<MetaEnvelope, Failure> {
    trial.solve(
        slot(work.0),
        &regtest_nu7(),
        Height(1),
        work.0,
        &work.2,
        RTT,
    )
}

/// What a gateway sends for `env` when the receiver acknowledged its
/// candidate, evicted it, and the sender does not know that yet.
pub(in super::super::super) fn after_a_stale_acknowledgement(
    parent: block::Hash,
    height: Height,
    env: &MetaEnvelope,
) -> MetaEnvelope {
    let network = regtest_nu7();
    let fields = CommitmentFields {
        chain_id: network.genesis_hash().0,
        compact: env.compact.clone(),
        manifest: env.manifest.clone(),
        profile_id: W2_PROFILE_ID,
        coding: env.coding,
        part_root: env.part_root,
        proposer_node: env.proposer_node,
    };
    let key = Key::new(parent, &fields);
    let work = (key, fields, env.clone());
    let mut trial = configured();
    trial.subscribe(slot(key));
    let ticket = offer(&mut trial, &work, Duration::ZERO);
    assert!(ticket.is_some(), "the candidate is valid");
    trial.evict(slot(key));
    let sent = trial.solve(slot(key), &network, height, key, env, RTT);
    assert_eq!((trial.stats.stale_acks, trial.stats.full), (1, 1));
    sent.expect("a miss sends the whole announcement")
}

/// The announcement that follows a stale acknowledgement brings the block's
/// hints even if their pieces come last to first.
#[test]
fn hints_join_in_reverse_after_a_stale_acknowledgement() {
    let (encoded, compact) = body();
    let mut env = make_envelope(
        block::Hash([7; 32]),
        encoded.coding,
        encoded.part_root,
        node_id(1),
    );
    env.manifest = Manifest::prepare(&encoded.coding, &compact, 10);
    env.compact = Some(compact.clone());
    let mut sent = after_a_stale_acknowledgement(block::Hash([1; 32]), Height(1), &env);
    assert_eq!(sent, *env);
    sent.compact = None;
    let config = BlockConfig {
        hint_mode: HintMode::Forward,
        ..BlockConfig::for_profile(Profile::W2)
    };
    let mut case = Table::with_envelope(config, sent, &compact);
    for at in (0..case.pieces()).rev() {
        assert_eq!(case.hints(), None);
        case.store(at);
    }
    assert_eq!(case.hints(), Some(compact));
}

#[test]
fn off_hit_and_forced_eviction() {
    for work in [proposal(), split_proposal(&[0x51])] {
        let slot = slot(work.0);
        for (enabled, evict) in [(false, false), (true, false), (true, true)] {
            let mut trial = Trial {
                enabled,
                ..configured()
            };
            trial.subscribe(slot);
            assert_eq!(offer(&mut trial, &work, Duration::ZERO).is_some(), enabled);
            if evict {
                trial.evict(slot);
            }
            assert_eq!(solve(&mut trial, &work), Ok(work.2.clone()));
            trial.disconnect(slot);
            assert_eq!(trial.lease_bytes(), 0);
            let stats = &trial.stats;
            assert_eq!(stats.hits, usize::from(enabled && !evict));
            assert_eq!(stats.full, 1 - stats.hits);
            assert_eq!(stats.sent_bytes > 0, enabled);
            assert_eq!(stats.wasted_bytes, if evict { stats.sent_bytes } else { 0 });
            assert_eq!(stats.stale_acks, usize::from(evict));
            assert_eq!(stats.parallel_requests, usize::from(evict));
            assert_eq!(stats.miss_penalty, if evict { RTT } else { Duration::ZERO });
            println!(
                "{:?} enabled={enabled} evict={evict} {stats:?}",
                work.0.format
            );
        }
    }
}

#[test]
fn solves_can_race_both_delivery_and_the_acknowledgement() {
    let old = proposal();
    let next = split_proposal(&[0x51]);
    let slot = slot(old.0);
    let mut trial = configured();
    trial.subscribe(slot);
    let stale = offer(&mut trial, &old, Duration::ZERO).unwrap();
    assert!(offer(&mut trial, &old, Duration::ZERO).is_none());
    let update = trial
        .send(slot, next.0, next.1.clone(), Duration::ZERO, MAX_OFFER)
        .unwrap();
    assert_eq!(solve(&mut trial, &old), Ok(old.2.clone()));
    assert_eq!(trial.stats.hits, 1);
    let ticket = update.ticket;
    assert!(trial.deliver(slot, &regtest_nu7(), next.0.parent, update));
    assert_eq!(solve(&mut trial, &next), Ok(next.2.clone()));
    assert_eq!(trial.stats.full, 1);
    assert_eq!(solve(&mut trial, &old), Ok(old.2.clone()));
    assert_eq!(trial.stats.stale_acks, 1);
    trial.reply(slot, ticket, true);
    trial.reply(slot, stale, true);
    assert_eq!(trial.stats.stale_acks, 2);
    assert_eq!(solve(&mut trial, &next), Ok(next.2.clone()));
    assert_eq!(trial.stats.hits, 2);
    assert_eq!(solve(&mut trial, &old), Ok(old.2));
    assert_eq!(trial.stats.full, 3);
}

#[test]
fn rejected_replacement_preserves_old_ack_and_can_retry() {
    let old = proposal();
    let next = split_proposal(&[0x51]);
    let slot = slot(old.0);
    let mut trial = configured();
    trial.subscribe(slot);
    let ack = offer(&mut trial, &old, Duration::ZERO).unwrap();
    let charge = trial.lease_bytes();
    let update = trial
        .send(slot, next.0, next.1.clone(), Duration::ZERO, MAX_OFFER)
        .unwrap();
    let ticket = update.ticket;
    let accepted = trial.deliver(slot, &regtest_nu7(), block::Hash([8; 32]), update);
    assert!(!accepted);
    trial.reply(slot, ticket, accepted);
    assert_eq!(trial.lease_bytes(), charge);
    assert!(trial.senders[&slot].acknowledged == Some(ack));
    assert_eq!(solve(&mut trial, &old), Ok(old.2));
    assert_eq!(trial.stats.hits, 1);
    assert!(offer(&mut trial, &next, Duration::from_secs(1)).is_some());
}

#[test]
fn bad_binding_is_a_fault_and_local_eviction_is_a_recoverable_miss() {
    let mut trial = configured();
    let mut work = split_proposal(&[0x51]);
    let slot = slot(work.0);
    assert!(offer(&mut trial, &work, Duration::ZERO).is_none());
    trial.subscribe(slot);
    assert!(trial
        .send(slot, work.0, work.1.clone(), Duration::ZERO, 0)
        .is_none());
    assert_eq!(solve(&mut trial, &work), Ok(work.2.clone()));
    offer(&mut trial, &work, Duration::ZERO).unwrap();
    work.2.binding.light_client_root[0] ^= 1;
    assert_eq!(solve(&mut trial, &work), Err(Failure::InvalidBinding));
    assert_eq!(trial.stats.full, 1);
    assert_eq!(trial.stats.parallel_requests, 0);
    work.2.binding.light_client_root[0] ^= 1;
    trial.evict(slot);
    assert_eq!(solve(&mut trial, &work), Ok(work.2.clone()));
    assert_eq!(trial.stats.parallel_requests, 1);
    offer(&mut trial, &work, Duration::ZERO).unwrap();
    assert_eq!(solve(&mut trial, &work), Ok(work.2.clone()));
    assert_eq!(trial.stats.hits, 1);
}

#[test]
fn competing_solves_have_distinct_bindings_and_reorgs_drop_stale_work() {
    let a = split_proposal(&[0x51]);
    let b = split_proposal(&[0x52]);
    assert_eq!(a.0, b.0);
    assert_ne!(a.2.block_id, b.2.block_id);
    let mut trial = configured();
    let slot = slot(a.0);
    trial.subscribe(slot);
    let ack = offer(&mut trial, &a, Duration::ZERO).unwrap();
    for work in [&a, &b] {
        assert_eq!(solve(&mut trial, work), Ok(work.2.clone()));
    }
    assert_eq!(trial.stats.hits, 2);
    trial.tip_changed(a.2.block_id);
    assert_eq!(trial.lease_bytes(), 0);
    trial.tip_changed(b.2.block_id);
    trial.reply(slot, ack, true);
    assert_eq!(solve(&mut trial, &a), Ok(a.2));
    assert_eq!(trial.stats.full, 1);
    assert_eq!(trial.stats.stale_acks, 1);
}

#[test]
fn a_full_size_replacement_fits_without_a_boundary_burst() {
    if NODE_PROFILE.max_block_bytes != 256_000_000 {
        return;
    }
    let (key, mut fields, _) = proposal();
    let coding = NODE_PROFILE.derive_coding(32_039 * 7990, 32_040).unwrap();
    let mut bytes = vec![compact::MODE];
    for index in 0..32_039u64 {
        bytes.extend_from_slice(&7990u32.to_le_bytes());
        bytes.extend_from_slice(&index.to_le_bytes());
    }
    bytes.resize(Compact::size(&coding).unwrap(), 0);
    let compact = Compact(bytes.into());
    fields.coding = coding;
    fields.part_root = compact.tree(&coding).unwrap().root();
    fields.compact = Some(compact.clone());
    let slot = slot(key);
    let mut trial = configured();
    trial.subscribe(slot);
    for (ms, entries, accepted) in [
        (999, 512, true),
        (999, 1024, true),
        (1001, 2048, false),
        (1999, 2048, true),
    ] {
        fields.manifest = Manifest::prepare(&coding, &compact, entries);
        let key = Key::new(key.parent, &fields);
        assert_eq!(key.format, MetaForm::Split);
        let offer = trial.send(
            slot,
            key,
            fields.clone(),
            Duration::from_millis(ms),
            MAX_OFFER,
        );
        assert_eq!(offer.is_some(), accepted);
        if let Some(offer) = offer {
            let ticket = offer.ticket;
            assert!(offer.bytes > 550_000);
            println!("full candidate at {ms} ms, {} bytes", offer.bytes);
            assert!(trial.deliver(slot, &regtest_nu7(), key.parent, offer));
            trial.reply(slot, ticket, true);
            assert!(trial.lease_bytes() > 550_000);
            assert!(trial.lease_bytes() <= trial.cache_limit);
        }
    }
    assert!(trial.stats.wasted_bytes > 1_100_000);
}

#[test]
fn delegated_sources_share_traffic_limits_but_keep_separate_candidates() {
    let first = proposal();
    let mut other = proposal();
    other.1.proposer_node = node_id(5);
    other.0 = Key::new(first.0.parent, &other.1);
    let mut trial = configured();
    trial.funded = 2;
    trial.subscribe(slot(first.0));
    trial.subscribe(slot(other.0));
    offer(&mut trial, &first, Duration::ZERO).unwrap();
    let charge = trial.lease_bytes();
    offer(&mut trial, &other, Duration::ZERO).unwrap();
    assert_eq!(trial.lease_bytes(), 2 * charge);
    assert_eq!(solve(&mut trial, &first), Ok(first.2.clone()));
    trial.disconnect(slot(first.0));
    trial.subscribe(slot(first.0));
    assert!(offer(&mut trial, &first, Duration::ZERO).is_none());
    trial.cache_limit = charge;
    assert!(offer(&mut trial, &first, Duration::from_secs(1)).is_none());
    assert_eq!(trial.lease_bytes(), charge);
}

#[test]
fn delayed_offers_cannot_replace_new_work_after_a_reconnect_or_reorg() {
    let old = proposal();
    let current = split_proposal(&[0x51]);
    let slot = slot(old.0);
    for reconnect in [true, false] {
        let mut trial = configured();
        trial.subscribe(slot);
        let delayed = trial
            .send(slot, old.0, old.1.clone(), Duration::ZERO, MAX_OFFER)
            .unwrap();
        if reconnect {
            trial.disconnect(slot);
            trial.subscribe(slot);
        } else {
            trial.tip_changed(block::Hash([9; 32]));
            trial.tip_changed(old.0.parent);
        }
        offer(&mut trial, &current, Duration::ZERO).unwrap();
        assert!(!trial.deliver(slot, &regtest_nu7(), old.0.parent, delayed));
        assert_eq!(solve(&mut trial, &current), Ok(current.2.clone()));
        assert_eq!(trial.stats.hits, 1);
        assert_eq!(trial.stats.parallel_requests, 0);
    }
}

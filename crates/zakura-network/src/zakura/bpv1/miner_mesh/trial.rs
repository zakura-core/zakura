//! Deterministic model of direct gateway subscriptions. The driver supplies
//! spare capacity after serving solved blocks and ordinary transactions.
//! No speculative send waits in a queue.

use std::{collections::BTreeMap, time::Duration};

use super::super::{compact::MAX_BYTES, profile::CODING_BYTES, split::MAX_MANIFEST_BYTES};
use super::*;

/// Match the number of preferred gateway places. The experiment allows one
/// maximum compact extension per second per gateway, plus offer overhead.
const MAX_GATEWAYS: usize = 10;
const KEY_BYTES: usize = 32 + 32 + 1 + 32;
const OFFER_BYTES: usize = KEY_BYTES + CODING_BYTES + 32;
const BYTES_PER_SECOND: usize = MAX_BYTES + OFFER_BYTES + MAX_MANIFEST_BYTES;

#[derive(Default)]
struct Stats {
    sent_bytes: usize,
    wasted_bytes: usize,
    hits: usize,
    full: usize,
    stale_acks: usize,
    miss_penalty: Duration,
}

#[derive(Default)]
struct Link {
    offers: u8,
    sent: Option<Key>,
    acknowledged: Option<Key>,
    cached: Option<Candidate>,
    unused_bytes: usize,
    spent: usize,
}

#[derive(Default)]
struct Trial {
    enabled: bool,
    links: BTreeMap<NodeId, Link>,
    second: u64,
    spent: usize,
    offers: usize,
    stats: Stats,
}

impl Trial {
    fn subscribe(&mut self, gateway: NodeId) {
        if self.enabled && self.links.len() < MAX_GATEWAYS {
            self.links.entry(gateway).or_default();
        }
    }

    /// Model a request with an allowance from the gateway. Charge the offer
    /// and extension even if the receiver refuses the candidate.
    fn offer(
        &mut self,
        gateway: NodeId,
        network: &Network,
        tip: block::Hash,
        key: Key,
        fields: CommitmentFields,
        now: Duration,
        spare: usize,
    ) -> Option<Key> {
        if spare == 0 || !self.links.contains_key(&gateway) {
            return None;
        }
        if now.as_secs() > self.second {
            self.second = now.as_secs();
            self.spent = 0;
            self.offers = 0;
            for link in self.links.values_mut() {
                link.spent = 0;
                link.offers = 0;
            }
        }
        let link = self.links.get_mut(&gateway)?;
        let bytes = OFFER_BYTES
            + fields.compact.as_ref()?.0.len()
            + fields.manifest.as_ref().map_or(0, |m| m.encoded_len());
        // Allow one initial offer and one replacement per second. The
        // count also bounds work when a sender offers tiny candidates.
        if link.sent == Some(key)
            || link.offers >= 2
            || self.offers >= 2 * MAX_GATEWAYS
            || bytes > spare
            || bytes > BYTES_PER_SECOND - link.spent
            || bytes > MAX_GATEWAYS * BYTES_PER_SECOND - self.spent
        {
            return None;
        }
        self.offers += 1;
        link.offers += 1;
        self.spent += bytes;
        link.spent += bytes;
        self.stats.sent_bytes += bytes;
        link.acknowledged = None;
        link.sent = Some(key);
        let Some(candidate) = Candidate::check(network, tip, key, fields) else {
            self.stats.wasted_bytes += bytes;
            return None;
        };
        self.stats.wasted_bytes += link.unused_bytes;
        link.unused_bytes = bytes;
        link.cached = Some(candidate);
        Some(key)
    }

    fn acknowledge(&mut self, gateway: NodeId, key: Key) {
        if let Some(link) = self.links.get_mut(&gateway) {
            if link.sent == Some(key) {
                link.acknowledged = Some(key);
            } else {
                self.stats.stale_acks += 1;
            }
        }
    }

    /// Eviction is local. The sender can still believe this key is cached.
    fn evict(&mut self, gateway: NodeId) {
        if let Some(link) = self.links.get_mut(&gateway) {
            self.stats.wasted_bytes += std::mem::take(&mut link.unused_bytes);
            link.cached = None;
        }
    }

    fn disconnect(&mut self, gateway: NodeId) {
        self.evict(gateway);
        self.links.remove(&gateway);
    }

    /// Send the original envelope immediately unless the peer acknowledged
    /// this exact work. A miss costs one modeled round trip for a request and
    /// retransmission. This excludes serialization, CPU and transfer time.
    fn solve(
        &mut self,
        gateway: NodeId,
        network: &Network,
        height: Height,
        key: Key,
        env: &MetaEnvelope,
        rtt: Duration,
    ) -> Option<MetaEnvelope> {
        let link = self
            .links
            .get_mut(&gateway)
            .filter(|link| link.acknowledged == Some(key));
        let Some(link) = link else {
            self.stats.full += 1;
            return Some(env.clone());
        };
        let reference = Reference {
            key,
            header: env.header_bytes.clone(),
            binding: env.binding.clone(),
        };
        let Some(candidate) = link.cached.as_ref().filter(|c| c.key == key) else {
            self.stats.stale_acks += 1;
            self.stats.miss_penalty += rtt;
            link.acknowledged = None;
            link.sent = None;
            self.stats.full += 1;
            return Some(env.clone());
        };
        let resolved = candidate.resolve(network, (env.block_id, height), reference)?;
        link.unused_bytes = 0;
        self.stats.hits += 1;
        Some(resolved)
    }
}

pub(in super::super) mod tests {
    use super::super::super::split::{HintMode, Manifest};
    use super::super::super::split_tests::{body, Table};
    use super::super::super::test_support::{make_envelope, node_id, regtest_nu7};
    use super::super::super::{BlockConfig, Profile};
    use super::super::tests::proposal;
    use super::*;

    const RTT: Duration = Duration::from_millis(70);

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
        let gateway = node_id(8);
        let mut trial = Trial {
            enabled: true,
            ..Default::default()
        };
        trial.subscribe(gateway);
        let now = Duration::ZERO;
        let ack = trial.offer(
            gateway,
            &network,
            parent,
            key,
            fields,
            now,
            BYTES_PER_SECOND,
        );
        trial.acknowledge(gateway, ack.expect("the candidate is valid"));
        trial.evict(gateway);
        let sent = trial.solve(gateway, &network, height, key, env, RTT);
        assert_eq!((trial.stats.stale_acks, trial.stats.full), (1, 1));
        sent.expect("a miss sends the whole announcement")
    }

    /// The announcement that follows a stale acknowledgement brings the block
    /// even if its hint pieces come last to first.
    #[test]
    fn a_stale_acknowledgement_and_reordered_hints_still_start_the_block() {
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
        let pieces = case.pieces();
        for at in (0..pieces).rev() {
            assert_eq!(case.hints(), None);
            case.store(at);
        }
        assert_eq!(case.hints(), Some(compact));
    }

    #[test]
    fn off_hit_and_forced_eviction() {
        let network = regtest_nu7();
        let (key, fields, env) = proposal();
        let gateway = node_id(8);
        for (enabled, evict) in [(false, false), (true, false), (true, true)] {
            let mut trial = Trial {
                enabled,
                ..Default::default()
            };
            trial.subscribe(gateway);
            if let Some(ack) = trial.offer(
                gateway,
                &network,
                key.parent,
                key,
                fields.clone(),
                Duration::ZERO,
                BYTES_PER_SECOND,
            ) {
                trial.acknowledge(gateway, ack);
            }
            if evict {
                trial.evict(gateway);
            }
            let delivered = trial.solve(gateway, &network, Height(1), key, &env, RTT);
            assert_eq!(delivered, Some(env.clone()));
            trial.disconnect(gateway);
            let stats = &trial.stats;
            assert_eq!(stats.hits, usize::from(enabled && !evict));
            assert_eq!(stats.full, 1 - stats.hits);
            assert_eq!(stats.sent_bytes > 0, enabled);
            assert_eq!(stats.wasted_bytes, if evict { stats.sent_bytes } else { 0 });
            assert_eq!(stats.stale_acks, usize::from(evict));
            assert_eq!(stats.miss_penalty, if evict { RTT } else { Duration::ZERO });
            println!(
                "enabled={enabled} evict={evict} hits={} full={} sent_bytes={} wasted_bytes={} stale_acks={} modeled_penalty_ms={}",
                stats.hits,
                stats.full,
                stats.sent_bytes,
                stats.wasted_bytes,
                stats.stale_acks,
                stats.miss_penalty.as_millis()
            );
        }
    }

    #[test]
    fn replacement_disarms_old_work_even_if_an_old_ack_arrives_late() {
        let network = regtest_nu7();
        let (key, fields, env) = proposal();
        let gateway = node_id(9);
        let mut trial = Trial {
            enabled: true,
            ..Default::default()
        };
        trial.subscribe(gateway);
        let offer = |trial: &mut Trial, offered, fields| {
            trial.offer(
                gateway,
                &network,
                key.parent,
                offered,
                fields,
                Duration::ZERO,
                BYTES_PER_SECOND,
            )
        };
        let ack = offer(&mut trial, key, fields.clone()).unwrap();
        let original = trial.stats.sent_bytes;
        assert!(offer(&mut trial, key, fields.clone()).is_none());
        assert_eq!(trial.stats.sent_bytes, original);
        assert_eq!(
            trial.solve(gateway, &network, Height(1), key, &env, RTT),
            Some(env.clone())
        );
        trial.acknowledge(gateway, ack);
        let mut next = fields.clone();
        next.proposer_node = node_id(4);
        let new_key = Key::new(key.parent, &next);
        let new_ack = offer(&mut trial, new_key, next).unwrap();
        trial.acknowledge(gateway, new_ack);
        trial.acknowledge(gateway, ack);
        assert_eq!(trial.links[&gateway].acknowledged, Some(new_key));
        assert_eq!(trial.stats.stale_acks, 1);
        assert_eq!(trial.stats.wasted_bytes, original);
        assert!(offer(&mut trial, key, fields).is_none());
        assert_eq!(
            trial.solve(gateway, &network, Height(1), key, &env, RTT),
            Some(env)
        );
        assert_eq!(trial.stats.full, 2);
        assert_eq!(trial.stats.miss_penalty, Duration::ZERO);
        trial.disconnect(gateway);
        assert_eq!(trial.stats.sent_bytes, trial.stats.wasted_bytes);
    }

    #[test]
    fn explicit_miss_rearms_bounded_offers_and_solved_blocks_always_go_first() {
        let network = regtest_nu7();
        let (key, fields, env) = proposal();
        let gateway = node_id(6);
        let mut trial = Trial {
            enabled: true,
            ..Default::default()
        };
        let offer = |trial: &mut Trial, now, spare| {
            trial.offer(
                gateway,
                &network,
                key.parent,
                key,
                fields.clone(),
                now,
                spare,
            )
        };
        let solve = |trial: &mut Trial| trial.solve(gateway, &network, Height(1), key, &env, RTT);
        assert!(offer(&mut trial, Duration::ZERO, BYTES_PER_SECOND).is_none());
        trial.subscribe(gateway);
        assert!(offer(&mut trial, Duration::ZERO, 0).is_none());
        assert!(offer(&mut trial, Duration::ZERO, OFFER_BYTES).is_none());
        assert_eq!(solve(&mut trial), Some(env.clone()));
        assert_eq!(trial.stats.sent_bytes, 0);
        for _ in 0..2 {
            let ack = offer(&mut trial, Duration::ZERO, BYTES_PER_SECOND).unwrap();
            trial.acknowledge(gateway, ack);
            trial.evict(gateway);
            assert_eq!(solve(&mut trial), Some(env.clone()));
        }
        assert!(offer(&mut trial, Duration::ZERO, BYTES_PER_SECOND).is_none());
        assert_eq!(solve(&mut trial), Some(env.clone()));
        assert_eq!(trial.stats.stale_acks, 2);
        let ack = offer(&mut trial, Duration::from_secs(1), BYTES_PER_SECOND).unwrap();
        trial.acknowledge(gateway, ack);
        assert_eq!(solve(&mut trial), Some(env));
        assert_eq!(trial.stats.hits, 1);
    }
    #[test]
    fn connection_churn_does_not_reset_the_global_work_limit() {
        let network = regtest_nu7();
        let (key, fields, _) = proposal();
        let mut trial = Trial {
            enabled: true,
            ..Default::default()
        };
        for seed in 0..=MAX_GATEWAYS {
            trial.subscribe(node_id(seed as u8));
        }
        assert_eq!(trial.links.len(), MAX_GATEWAYS);
        let gateway = node_id(0);
        for turn in 0..=2 * MAX_GATEWAYS {
            trial.disconnect(gateway);
            trial.subscribe(gateway);
            let ack = trial.offer(
                gateway,
                &network,
                key.parent,
                key,
                fields.clone(),
                Duration::ZERO,
                BYTES_PER_SECOND,
            );
            assert_eq!(ack.is_some(), turn < 2 * MAX_GATEWAYS);
        }
    }
}

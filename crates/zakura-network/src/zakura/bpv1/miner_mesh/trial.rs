//! Deterministic model of direct subscriptions. The driver supplies spare
//! capacity after serving solved blocks and ordinary transactions.

use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

use super::super::{compact::MAX_BYTES, profile::CODING_BYTES, split::MAX_MANIFEST_BYTES};
use super::*;
use crate::zakura::transport::MAX_PREFERRED_GATEWAYS;

const KEY_BYTES: usize = 32 + 32 + 1 + 32;
const OFFER_BYTES: usize = KEY_BYTES + CODING_BYTES + 32;
const MAX_OFFER: usize = MAX_BYTES + OFFER_BYTES + MAX_MANIFEST_BYTES;

/// Each funded subscription names both the transport and the template source.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
struct Slot {
    gateway: NodeId,
    proposer: NodeId,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct Ticket {
    sequence: u64,
    key: Key,
}

struct Offer {
    ticket: Ticket,
    fields: CommitmentFields,
    bytes: usize,
}

#[derive(Default)]
struct Sender {
    pending: Option<Ticket>,
    acknowledged: Option<Ticket>,
}

impl Sender {
    fn begin(&mut self, ticket: Ticket) -> bool {
        if self.pending.is_some() || self.reference(ticket.key).is_some() {
            return false;
        }
        self.pending = Some(ticket);
        true
    }

    /// A rejection clears the pending offer and preserves the prior ACK.
    fn reply(&mut self, ticket: Ticket, accepted: bool) -> bool {
        if self.pending != Some(ticket) {
            return false;
        }
        self.pending = None;
        if accepted {
            self.acknowledged = Some(ticket);
        }
        true
    }

    fn reference(&self, key: Key) -> Option<Ticket> {
        self.acknowledged.filter(|ack| ack.key == key)
    }

    fn miss(&mut self, ticket: Ticket) {
        if self.acknowledged == Some(ticket) {
            self.acknowledged = None;
        }
    }
}

#[derive(Default)]
struct Receiver {
    sequence_floor: u64,
    cached: Option<Candidate>,
    unused_bytes: usize,
}

#[derive(Debug, PartialEq, Eq)]
enum Failure {
    Miss,
    InvalidBinding,
}

impl Receiver {
    fn evict(&mut self) -> usize {
        self.cached = None;
        std::mem::take(&mut self.unused_bytes)
    }

    fn install(&mut self, candidate: Candidate, bytes: usize) -> usize {
        self.cached = Some(candidate);
        std::mem::replace(&mut self.unused_bytes, bytes)
    }

    fn receive(
        &mut self,
        network: &Network,
        admitted: (block::Hash, Height),
        reference: Reference,
    ) -> Result<Resolved, Failure> {
        let candidate = self
            .cached
            .as_ref()
            .filter(|c| c.key == reference.key)
            .ok_or(Failure::Miss)?;
        let hit = candidate
            .resolve(network, admitted, reference)
            .ok_or(Failure::InvalidBinding)?;
        self.unused_bytes = 0;
        Ok(hit)
    }
}

#[derive(Default, Debug)]
struct Stats {
    sent_bytes: usize,
    wasted_bytes: usize,
    hits: usize,
    full: usize,
    stale_acks: usize,
    miss_penalty: Duration,
    parallel_requests: usize,
}

#[derive(Default)]
struct Trial {
    enabled: bool,
    funded: usize,
    cache_limit: u64,
    senders: BTreeMap<Slot, Sender>,
    receivers: BTreeMap<Slot, Receiver>,
    recent: VecDeque<(Duration, NodeId)>,
    sequence: u64,
    stats: Stats,
}

impl LeaseSized for Trial {
    fn lease_bytes(&self) -> u64 {
        self.receivers
            .values()
            .filter_map(|r| r.cached.as_ref())
            .map(LeaseSized::lease_bytes)
            .sum()
    }
}

impl Trial {
    /// The caller supplies independently negotiated subscriptions only.
    fn subscribe(&mut self, slot: Slot) {
        if self.enabled && self.senders.len() < self.funded.min(MAX_PREFERRED_GATEWAYS) {
            self.senders.entry(slot).or_default();
            self.receivers.entry(slot).or_insert_with(|| Receiver {
                sequence_floor: self.sequence,
                ..Default::default()
            });
        }
    }

    /// Charge at most two full-size offers per gateway in any second.
    /// The ledger survives disconnects. Count tiny offers equally to cap CPU.
    fn send(
        &mut self,
        slot: Slot,
        key: Key,
        fields: CommitmentFields,
        now: Duration,
        spare: usize,
    ) -> Option<Offer> {
        let bytes = OFFER_BYTES
            + fields.compact.as_ref()?.0.len()
            + fields.manifest.as_ref().map_or(0, |m| m.encoded_len());
        if bytes > MAX_OFFER || bytes > spare || key.proposer != slot.proposer {
            return None;
        }
        while self
            .recent
            .front()
            .is_some_and(|(at, _)| now.saturating_sub(*at) >= Duration::from_secs(1))
        {
            self.recent.pop_front();
        }
        if self.recent.len() >= 2 * self.funded.min(MAX_PREFERRED_GATEWAYS)
            || self
                .recent
                .iter()
                .filter(|(_, peer)| *peer == slot.gateway)
                .count()
                >= 2
        {
            return None;
        }
        let ticket = Ticket {
            sequence: self.sequence.checked_add(1)?,
            key,
        };
        if !self.senders.get_mut(&slot)?.begin(ticket) {
            return None;
        }
        self.sequence = ticket.sequence;
        self.recent.push_back((now, slot.gateway));
        self.stats.sent_bytes += bytes;
        Some(Offer {
            ticket,
            fields,
            bytes,
        })
    }

    /// Delivery and the reply are separate events so solves can race either.
    fn deliver(&mut self, slot: Slot, network: &Network, tip: block::Hash, offer: Offer) -> bool {
        let used = self.lease_bytes();
        // A reconnect or tip change retires old work even if the same
        // parent becomes best again. Drop it before checking the tree.
        let Some(receiver) = self
            .receivers
            .get_mut(&slot)
            .filter(|r| r.sequence_floor < offer.ticket.sequence)
        else {
            self.stats.wasted_bytes += offer.bytes;
            return false;
        };
        receiver.sequence_floor = offer.ticket.sequence;
        if let Some(candidate) = Candidate::check(network, tip, offer.ticket.key, offer.fields) {
            let prior = receiver.cached.as_ref().map_or(0, LeaseSized::lease_bytes);
            if candidate.key.proposer == slot.proposer
                && used - prior + candidate.lease_bytes() <= self.cache_limit
            {
                self.stats.wasted_bytes += receiver.install(candidate, offer.bytes);
                return true;
            }
        }
        self.stats.wasted_bytes += offer.bytes;
        false
    }

    fn reply(&mut self, slot: Slot, ticket: Ticket, accepted: bool) {
        if !self
            .senders
            .get_mut(&slot)
            .is_some_and(|s| s.reply(ticket, accepted))
            && accepted
        {
            self.stats.stale_acks += 1;
        }
    }

    /// Eviction is local. The sender can still believe this key is cached.
    fn evict(&mut self, slot: Slot) {
        if let Some(receiver) = self.receivers.get_mut(&slot) {
            self.stats.wasted_bytes += receiver.evict();
        }
    }

    fn disconnect(&mut self, slot: Slot) {
        self.evict(slot);
        self.senders.remove(&slot);
        self.receivers.remove(&slot);
    }

    fn tip_changed(&mut self, tip: block::Hash) {
        for sender in self.senders.values_mut() {
            sender.pending = None;
            sender.acknowledged = sender.acknowledged.filter(|t| t.key.parent == tip);
        }
        for receiver in self.receivers.values_mut() {
            receiver.sequence_floor = self.sequence;
            if receiver
                .cached
                .as_ref()
                .is_some_and(|c| c.key.parent != tip)
            {
                self.stats.wasted_bytes += receiver.evict();
            }
        }
    }

    /// The model returns the fully joined metadata for comparison. A miss
    /// triggers ordinary retrieval in parallel with immediate retransmission.
    /// Charge one round trip assuming the other supplier never responds.
    fn solve(
        &mut self,
        slot: Slot,
        network: &Network,
        height: Height,
        key: Key,
        env: &MetaEnvelope,
        rtt: Duration,
    ) -> Result<MetaEnvelope, Failure> {
        let Some(ticket) = self.senders.get(&slot).and_then(|s| s.reference(key)) else {
            self.stats.full += 1;
            return Ok(env.clone());
        };
        let reference = Reference {
            key,
            header: env.header_bytes.clone(),
            binding: env.binding.clone(),
        };
        let receiver = self
            .receivers
            .get_mut(&slot)
            .expect("a subscription funds both endpoints");
        match receiver.receive(network, (env.block_id, height), reference) {
            Ok(mut hit) => {
                self.stats.hits += 1;
                if hit.split_hints.is_some() {
                    hit.announcement.compact = hit.split_hints;
                }
                Ok(hit.announcement)
            }
            Err(Failure::Miss) => {
                self.stats.stale_acks += 1;
                self.stats.parallel_requests += 1;
                self.stats.miss_penalty += rtt;
                self.senders
                    .get_mut(&slot)
                    .expect("the sender issued the reference")
                    .miss(ticket);
                self.stats.full += 1;
                Ok(env.clone())
            }
            Err(fault) => Err(fault),
        }
    }
}

#[path = "trial_tests.rs"]
pub(in super::super) mod tests;

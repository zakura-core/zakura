//! Pure path-estimate machine (`PeerPaths`, `decision-12`).
//!
//! `PeerPaths` stores the latest optional `(min_rtt, rate_in, rate_out)`
//! observation for each live peer connection and computes the single quantity
//! every BPv1 routing choice compares: **when a part requested from a peer
//! would arrive at this node**.
//!
//! Path estimates are strictly routing hints — never a peer fault (`bpv1-40`),
//! and entries are created and dropped 1:1 with live connections (`bpv1-65`).

use std::time::Duration;

use zakura_quic::NodeId;
use zakura_rt::{collections::HashMap, time::Instant};

use super::{peer::SLOW_X, wire::PROPAGATION_DEPTH};

#[cfg(test)]
mod tests;

/// Fallback bandwidth (100 KB/s) used when no peer in the table has a measured
/// bandwidth (`decision-3`).
pub const DEFAULT_UNMEASURED_RATE_BPS: u64 = 100_000;

/// The aggregate rate at which one holder pushes a part to every peer,
/// in bytes per second. B5 measured about 650 Mbit/s across 78 QUIC
/// streams on a basic droplet, well below one fast link's rate.
pub const HOLDER_EGRESS_BYTES_PER_SEC: u64 = 80_000_000;

/// One peer's path as IO measured it.
///
/// Every field is optional: a missing field falls back to the median over
/// currently measured peers, or `(0 ms, 100 KB/s)` when no peer is measured.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct PathEstimate {
    /// Minimum observed round-trip time for this peer.
    pub min_rtt: Option<Duration>,
    /// Bytes per second this peer delivers to this node.
    pub rate_in: Option<u64>,
    /// Bytes per second this node delivers to this peer.
    pub rate_out: Option<u64>,
    /// Recent transport loss in parts per million. Absence leaves the estimate unpenalized.
    pub loss_ppm: Option<u32>,
}

/// Which direction of a path an estimate describes.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum PathDirection {
    /// Data a peer sends to this node (`rate_in`): pulls.
    Pull,
    /// Data this node sends to a peer (`rate_out`): proposer seeds.
    Seed,
}

/// Relay scoring inputs stay valid until the next path refresh.
#[cfg(not(zakura_sim))]
#[derive(Clone, Copy)]
pub(super) struct RelayPath {
    rtt: Duration,
    rate_bps: u64,
}

#[cfg(not(zakura_sim))]
impl RelayPath {
    pub(super) fn eta(self, ahead: u64, bytes: u64) -> Duration {
        arrival_duration(self.rtt, ahead.saturating_add(bytes), self.rate_bps)
    }
}

/// One arrival estimate and the path terms it used (`decision-12`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Arrival {
    /// When the last requested byte would arrive.
    pub at: Instant,
    /// RTT used for the estimate.
    pub rtt: Duration,
    /// Bandwidth used for the estimate, in bytes per second (always `>= 1`).
    pub rate_bps: u64,
}

impl Arrival {
    /// Whether the path takes `bytes` of a `part_bytes` part behind
    /// `ahead_bytes`. The pull cap is the same for every form of a part.
    pub(super) fn has_room(&self, ahead_bytes: u64, bytes: u64, part_bytes: u64) -> bool {
        let cap = part_bytes
            .saturating_mul(2)
            .max(transfer_bytes(self.rtt, self.rate_bps).saturating_mul(2));
        ahead_bytes.saturating_add(bytes) <= cap
    }
}

/// Medians over measured peers, recomputed whenever an entry changes.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct Medians {
    rtt: Duration,
    rate_in: u64,
    rate_out: u64,
    /// Median path loss over peers with a loss estimate, in parts per
    /// million; zero when none has one.
    loss_ppm: u32,
}

impl Default for Medians {
    fn default() -> Self {
        Self {
            rtt: Duration::ZERO,
            rate_in: DEFAULT_UNMEASURED_RATE_BPS,
            rate_out: DEFAULT_UNMEASURED_RATE_BPS,
            loss_ppm: 0,
        }
    }
}

/// How long a delivery-rate sample counts toward a peer's bandwidth: the
/// time `PROPAGATION_DEPTH` blocks take at the target spacing, so the
/// estimate spans many blocks (decision-21).
pub const RATE_WINDOW: Duration = Duration::from_secs(
    PROPAGATION_DEPTH as u64 * zakura_chain::parameters::POST_BLOSSOM_POW_TARGET_SPACING as u64,
);

/// One delivery-rate sample from a `Want` that received parts (decision-21).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct RateSample {
    /// Bytes of the parts attributed to the `Want`.
    pub bytes: u64,
    /// When this node queued the `Want`.
    pub sent_at: Instant,
    /// When the first attributed part arrived.
    pub first_at: Instant,
    /// When the last attributed part arrived.
    pub last_at: Instant,
}

/// A recency-weighted delivery rate over BPv1 delivery-rate samples.
/// A higher sample moves the rate halfway to it, and a lower one
/// a quarter of the way, so a supplier that slows registers within one or
/// two blocks. A sample after two quiet `RATE_WINDOW`s replaces the rate.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
struct RateEwma {
    at: Option<Instant>,
    rate: u64,
}

impl RateEwma {
    fn record(&mut self, at: Instant, sample: u64) {
        let stale = self
            .at
            .is_none_or(|last| at.saturating_duration_since(last) >= RATE_WINDOW * 2);
        let (old, sample) = (u128::from(self.rate), u128::from(sample));
        let rate = if stale || old == 0 {
            sample
        } else if sample >= old {
            (old + sample).div_ceil(2)
        } else {
            (old * 3 + sample) / 4
        };
        self.rate = u64::try_from(rate).unwrap_or(u64::MAX);
        self.at = Some(self.at.map_or(at, |last| last.max(at)));
    }

    fn get(&self) -> u64 {
        self.rate
    }
}

/// How long a peer's deadline-miss score takes to halve. Blocks
/// arrive 25 to 75 s apart, so a 90 s half-life keeps a slow peer's misses
/// across blocks, where 30 s forgot most of a miss.
pub const MISS_HALF_LIFE: Duration = Duration::from_secs(90);

/// One deadline miss, in the milli-miss units of [`PeerPaths::decayed_misses_milli`].
const MISS_UNIT: u32 = 1_000;

/// A peer whose decayed miss score reaches this many misses is degraded.
pub const DEGRADED_MISSES: u32 = 3;

/// A decayed miss score below this ignores the transport's sticky rate.
const RECENT_MISS_MILLI: u32 = MISS_UNIT / 4;

/// The default [`PeerPaths::is_degraded`] loss threshold: 2.5%.
pub const DEFAULT_HOLDER_MAX_LOSS_PPM: u32 = 25_000;

/// The default share of `spread`'s eligible holders that degraded-holder
/// exclusion may drop: 20%, in parts per million.
pub const DEFAULT_MAX_DEGRADED_HOLDER_PPM: u32 = 200_000;

/// `value` after `elapsed` of decay that halves it every `half_life`: whole
/// half-lives shift it, and the rest of a half-life scales it linearly
/// toward the next halving. A zero half-life decays nothing.
pub(super) fn decay(value: u32, elapsed: Duration, half_life: Duration) -> u32 {
    let half = half_life.as_nanos();
    if half == 0 {
        return value;
    }
    let elapsed = elapsed.as_nanos();
    let halvings = elapsed / half;
    if halvings >= 32 {
        return 0;
    }
    let shifted = u128::from(value >> halvings);
    let rest = elapsed % half;
    // 2^-x is about 1 - x/2 within one half-life.
    let scaled = shifted - shifted * rest / (2 * half);
    u32::try_from(scaled).unwrap_or(u32::MAX)
}

/// A deadline-miss score at `at`, in milli-misses, that halves every
/// [`MISS_HALF_LIFE`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct MissScore {
    milli: u32,
    at: Instant,
}

impl MissScore {
    /// The score at `now`.
    fn at(&self, now: Instant) -> u32 {
        decay(
            self.milli,
            now.saturating_duration_since(self.at),
            MISS_HALF_LIFE,
        )
    }
}

/// `rate` scaled down for the peer's path loss and recent deadline misses:
/// `rate * 1e6 / (1e6 + 8 * loss_ppm + 500_000 * misses)`. At 0.1% loss
/// and no misses the rate drops 0.8%; at 10% loss and two misses it drops
/// about 2.8 times.
pub fn effective_rate(rate: u64, loss_ppm: u32, misses_milli: u32) -> u64 {
    let loss = u128::from(loss_ppm.min(500_000));
    let misses = u128::from(misses_milli);
    let denominator = 1_000_000 + 8 * loss + 500 * misses;
    let scaled = u128::from(rate) * 1_000_000 / denominator;
    u64::try_from(scaled).unwrap_or(u64::MAX).max(1)
}

/// Pure per-node table of peer path estimates.
#[derive(Clone, Debug)]
pub struct PeerPaths {
    entries: HashMap<NodeId, PathEstimate>,
    /// Per-response delivery-rate samples, per live connection (decision-21).
    samples: HashMap<NodeId, RateEwma>,
    /// Decaying deadline-miss scores of peers that turned a pull or push
    /// late.
    misses: HashMap<NodeId, MissScore>,
    medians: Medians,
    /// Loss above which a peer is degraded, in parts per million.
    max_loss_ppm: u32,
    /// The latest time the table has seen, which decays miss scores.
    now: Option<Instant>,
    /// Reusable scratch buffer for computing medians without per-tick allocation.
    scratch: Vec<u128>,
}

impl Default for PeerPaths {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            samples: HashMap::new(),
            misses: HashMap::new(),
            medians: Medians::default(),
            max_loss_ppm: DEFAULT_HOLDER_MAX_LOSS_PPM,
            now: None,
            scratch: Vec::new(),
        }
    }
}

impl PeerPaths {
    /// Creates an empty path table.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the loss above which [`Self::is_degraded`] marks a peer.
    pub fn with_max_loss_ppm(mut self, max_loss_ppm: u32) -> Self {
        self.max_loss_ppm = max_loss_ppm;
        self
    }

    /// Advances the table's clock, which decays miss scores.
    pub fn tick(&mut self, now: Instant) {
        if self.now.is_none_or(|seen| now > seen) {
            self.now = Some(now);
        }
    }

    /// Records that `peer` turned a pull or push late. Its miss
    /// score rises by one, and its delivery rate halves, down to the
    /// unmeasured rate, so the next plan prefers another supplier.
    pub fn record_miss(&mut self, peer: NodeId, now: Instant) {
        self.tick(now);
        let milli = self.decayed_misses_milli(&peer).saturating_add(MISS_UNIT);
        self.misses.insert(peer, MissScore { milli, at: now });
        let base = self
            .samples
            .get(&peer)
            .map(RateEwma::get)
            .filter(|&rate| rate > 0)
            .or_else(|| self.entries.get(&peer).and_then(|e| e.rate_in));
        if let Some(base) = base {
            let halved = (base / 2).max(base.min(DEFAULT_UNMEASURED_RATE_BPS));
            self.samples.insert(
                peer,
                RateEwma {
                    at: Some(now),
                    rate: halved,
                },
            );
        }
        self.recompute_medians();
    }

    /// `peer`'s miss score at the table's clock, in thousandths of a miss.
    pub fn decayed_misses_milli(&self, peer: &NodeId) -> u32 {
        let Some(score) = self.misses.get(peer) else {
            return 0;
        };
        self.now.map_or(score.milli, |now| score.at(now))
    }

    /// Whether `peer` is degraded: its excess loss
    /// ([`Self::excess_loss_ppm`]) exceeds the configured maximum, or it
    /// missed [`DEGRADED_MISSES`] deadlines recently.
    pub fn is_degraded(&self, peer: &NodeId) -> bool {
        self.is_loss_degraded(peer) || self.is_miss_degraded(peer)
    }

    /// Whether `peer`'s excess loss exceeds the configured maximum.
    pub fn is_loss_degraded(&self, peer: &NodeId) -> bool {
        self.excess_loss_ppm(peer) > self.max_loss_ppm
    }

    /// Whether `peer` missed [`DEGRADED_MISSES`] deadlines recently.
    pub fn is_miss_degraded(&self, peer: &NodeId) -> bool {
        self.decayed_misses_milli(peer) >= DEGRADED_MISSES * MISS_UNIT
    }

    /// The median path loss over peers with a loss estimate, in parts per
    /// million, or zero when no peer has one.
    pub fn median_loss_ppm(&self) -> u32 {
        self.medians.loss_ppm
    }

    /// `peer`'s path loss above the median peer loss, in parts per million;
    /// zero without a loss estimate. Loss that every path shares,
    /// such as a proposer dropping its own outbound packets on a stolen
    /// CPU, is this node's, not the peer's.
    pub fn excess_loss_ppm(&self, peer: &NodeId) -> u32 {
        self.get(peer)
            .and_then(|path| path.loss_ppm)
            .map_or(0, |loss| loss.saturating_sub(self.medians.loss_ppm))
    }

    /// `rate` scaled by `peer`'s loss and recent misses ([`effective_rate`]).
    fn penalized(&self, peer: &NodeId, rate: u64) -> u64 {
        let loss = self.excess_loss_ppm(peer);
        effective_rate(rate, loss, self.decayed_misses_milli(peer))
    }

    /// The bytes `peer` delivers in one RTT at its pull bandwidth: one
    /// bandwidth-delay product.
    pub fn pull_bdp(&self, peer: &NodeId) -> u64 {
        let (rtt, rate_bps) = self.resolve(peer, PathDirection::Pull);
        transfer_bytes(rtt, rate_bps)
    }

    /// Records or replaces a live connection's path estimate (`bpv1-65`).
    pub fn observe(&mut self, peer: NodeId, estimate: PathEstimate) {
        self.observe_batch([(peer, estimate)]);
    }

    /// Records or replaces the path estimates of several live connections
    /// (`bpv1-65`), then recomputes the medians once. The driver's path tick
    /// observes every live peer in one batch.
    pub fn observe_batch(&mut self, estimates: impl IntoIterator<Item = (NodeId, PathEstimate)>) {
        let mut observed = false;
        for (peer, estimate) in estimates {
            let normalized = PathEstimate {
                min_rtt: estimate.min_rtt,
                rate_in: estimate.rate_in.filter(|&r| r > 0),
                rate_out: estimate.rate_out.filter(|&r| r > 0),
                loss_ppm: estimate.loss_ppm.map(|loss| loss.min(1_000_000)),
            };
            if self.entries.get(&peer) != Some(&normalized) {
                self.entries.insert(peer, normalized);
                observed = true;
            }
        }
        if observed {
            self.recompute_medians();
        }
    }

    /// Records one delivery-rate sample from `peer` (decision-21, 03 §6.4):
    /// `transfer = max(t_last − t_sent − min_rtt, t_last − t_first)` and
    /// `rate = bytes / transfer`. Returns the sample's rate. A transfer that
    /// rounds to zero counts as one millisecond.
    pub fn record_sample(&mut self, peer: NodeId, sample: RateSample) -> u64 {
        let min_rtt = self.resolve(&peer, PathDirection::Pull).0;
        let transfer = sample
            .last_at
            .saturating_duration_since(sample.sent_at)
            .saturating_sub(min_rtt)
            .max(sample.last_at.saturating_duration_since(sample.first_at))
            .max(Duration::from_millis(1));
        let rate = u128::from(sample.bytes).saturating_mul(1_000_000_000) / transfer.as_nanos();
        let rate = u64::try_from(rate).unwrap_or(u64::MAX);
        self.tick(sample.last_at);
        self.samples
            .entry(peer)
            .or_default()
            .record(sample.last_at, rate);
        self.recompute_medians();
        rate
    }

    /// `peer`'s bandwidth to this node: the larger of its recency-weighted
    /// delivery rate and the transport's `rate_in` (decision-21). The
    /// transport keeps a windowed max, so a peer that missed a deadline in
    /// the last minute uses its delivery rate alone.
    fn bw_in(&self, peer: &NodeId) -> Option<u64> {
        let sampled = self.samples.get(peer).map(RateEwma::get).filter(|&r| r > 0);
        let rate_in = self.entries.get(peer).and_then(|e| e.rate_in);
        if sampled.is_some() && self.decayed_misses_milli(peer) >= RECENT_MISS_MILLI {
            return sampled;
        }
        rate_in.max(sampled)
    }

    /// Drops the path entry when a connection ends (`bpv1-65`).
    pub fn remove(&mut self, peer: &NodeId) -> bool {
        self.misses.remove(peer);
        let had_samples = self.samples.remove(peer).is_some();
        let removed = self.entries.remove(peer).is_some();
        if removed || had_samples {
            self.recompute_medians();
        }
        removed
    }

    /// Number of tracked live connections (`path.entries` gauge).
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when no peers are tracked.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the raw estimate stored for `peer`, if any.
    pub fn get(&self, peer: &NodeId) -> Option<PathEstimate> {
        self.entries.get(peer).copied()
    }

    /// Counts peers lacking either `min_rtt` or `rate_in` (`path.unmeasured_peers`).
    pub fn unmeasured_pull_peers(&self) -> usize {
        self.entries
            .values()
            .filter(|e| e.min_rtt.is_none() || e.rate_in.is_none())
            .count()
    }

    /// Median `min_rtt` across measured peers, or `Duration::ZERO` if none.
    pub fn median_rtt(&self) -> Duration {
        self.medians.rtt
    }

    /// Median bandwidth in `direction` across measured peers, or 100 KB/s if none.
    pub fn median_rate(&self, direction: PathDirection) -> u64 {
        match direction {
            PathDirection::Pull => self.medians.rate_in,
            PathDirection::Seed => self.medians.rate_out,
        }
    }

    /// The round trip that plans of pulls from `peer` assume.
    pub(super) fn pull_rtt(&self, peer: &NodeId) -> Duration {
        self.resolve(peer, PathDirection::Pull).0
    }

    /// Estimates when `bytes` sent through `peer` in `direction` would arrive,
    /// behind the `ahead_bytes` the peer already owes:
    /// `now + rtt + (ahead + bytes) / bw`.
    fn arrival(
        &self,
        peer: &NodeId,
        direction: PathDirection,
        ahead_bytes: u64,
        bytes: u64,
        now: Instant,
    ) -> Arrival {
        let (rtt, rate_bps) = self.resolve(peer, direction);
        Arrival {
            at: now + arrival_duration(rtt, ahead_bytes.saturating_add(bytes), rate_bps),
            rtt,
            rate_bps,
        }
    }

    /// Only supplier selection discounts the measured rate. Deadlines
    /// and the pull window use the original arrival estimate.
    pub(super) fn ranked_duration(&self, peer: &NodeId, arrival: &Arrival, bytes: u64) -> Duration {
        arrival_duration(arrival.rtt, bytes, self.penalized(peer, arrival.rate_bps))
    }

    /// When `bytes` pulled from `peer` behind `ahead_bytes` would arrive.
    pub fn pull_arrival(
        &self,
        peer: &NodeId,
        ahead_bytes: u64,
        bytes: u64,
        now: Instant,
    ) -> Arrival {
        self.arrival(peer, PathDirection::Pull, ahead_bytes, bytes, now)
    }

    /// How long `bytes` this node pushes to `peer` take to arrive:
    /// `rtt + bytes / rate_out`.
    pub fn seed_time(&self, peer: &NodeId, bytes: u64) -> Duration {
        let (rtt, rate_bps) = self.resolve(peer, PathDirection::Seed);
        arrival_duration(rtt, bytes, rate_bps)
    }

    /// Apply the same loss and miss penalties as supplier selection.
    #[cfg(not(zakura_sim))]
    pub(super) fn relay_path(&self, peer: &NodeId) -> RelayPath {
        let (rtt, rate) = self.resolve(peer, PathDirection::Seed);
        RelayPath {
            rtt,
            rate_bps: self.penalized(peer, rate),
        }
    }

    /// Independent reference for the replay and cache equivalence tests.
    #[cfg(all(test, not(zakura_sim)))]
    pub(super) fn ranked_seed_time(&self, peer: &NodeId, ahead: u64, bytes: u64) -> Duration {
        let arrival = self.arrival(peer, PathDirection::Seed, ahead, bytes, Instant::now());
        self.ranked_duration(peer, &arrival, ahead.saturating_add(bytes))
    }

    /// The rate at which `holder` pushes one copy of each part to its
    /// slowest peer, `push_rate(H)`. This node cannot see the holder's
    /// paths, so the holder's bandwidth to this node stands in, or the median
    /// when unmeasured.
    pub fn push_rate(&self, holder: &NodeId) -> u64 {
        self.resolve(holder, PathDirection::Pull).1
    }

    /// How long until `holder` has pushed `pushed_bytes` to its slowest peer,
    /// once this node seeds it `seed_bytes`:
    /// `seed_arrival(H) + rtt(H) + pushed_bytes / push_rate(H)`
    /// (decision-19). With all of the holder's pushed
    /// bytes this is `finish(H)`; with those through one part, the part's
    /// `push_arrival`.
    pub fn push_arrival(&self, holder: &NodeId, seed_bytes: u64, pushed_bytes: u64) -> Duration {
        let (rtt, push_rate) = self.resolve(holder, PathDirection::Pull);
        self.seed_time(holder, seed_bytes)
            .saturating_add(arrival_duration(rtt, pushed_bytes, push_rate))
    }

    /// Effective aggregate egress rate of a `Spread` holder: starts from
    /// `baseline` (typically [`HOLDER_EGRESS_BYTES_PER_SEC`]) rather than the
    /// single-connection inbound `rate_in`, and penalizes only by excess path
    /// loss above the peer median and decayed deadline misses.
    pub fn holder_egress_rate(&self, holder: &NodeId, baseline: u64) -> u64 {
        effective_rate(
            baseline.max(1),
            self.excess_loss_ppm(holder),
            self.decayed_misses_milli(holder),
        )
    }

    /// Estimates `Spread` holder push completion using [`Self::holder_egress_rate`]
    /// for the aggregate `recipients`-peer fanout rather than single-stream
    /// `rate_in`, while keeping single-link [`Self::seed_time`] for Hop 1.
    pub fn push_arrival_homogeneous(
        &self,
        holder: &NodeId,
        seed_bytes: u64,
        pushed_bytes: u64,
        recipients: u64,
        baseline: u64,
    ) -> Duration {
        let (rtt, _) = self.resolve(holder, PathDirection::Pull);
        let rate = self.holder_egress_rate(holder, baseline);
        let egress_bytes = pushed_bytes.saturating_mul(recipients.max(1));
        self.seed_time(holder, seed_bytes)
            .saturating_add(arrival_duration(rtt, egress_bytes, rate))
    }

    /// Estimate full holder egress with a penalty from the locally observed
    /// path loss and the holder's recent deadline misses
    /// ([`effective_rate`]). `egress_cap` bounds the holder's push rate
    /// before the penalty.
    pub fn push_arrival_with_loss(
        &self,
        holder: &NodeId,
        seed_bytes: u64,
        pushed_bytes: u64,
        recipients: u64,
        egress_cap: Option<u64>,
    ) -> Duration {
        let (rtt, rate) = self.resolve(holder, PathDirection::Pull);
        let rate = egress_cap.map_or(rate, |cap| rate.min(cap.max(1)));
        let rate = self.penalized(holder, rate);
        let egress_bytes = pushed_bytes.saturating_mul(recipients.max(1));
        self.seed_time(holder, seed_bytes)
            .saturating_add(arrival_duration(rtt, egress_bytes, rate))
    }

    /// The `spread` holder policy's candidates: nearby, low-loss peers
    /// first, then the others by seed arrival, until there are at least
    /// `target`. Nearby means within 1.5 times the first quartile's RTT, at
    /// least 20 ms. Without any measured RTT it falls back to
    /// [`Self::eligible_seed_peers`].
    pub fn spread_seed_peers(
        &self,
        candidates: &[NodeId],
        share_bytes: u64,
        target: usize,
    ) -> Vec<NodeId> {
        let mut measured: Vec<_> = candidates
            .iter()
            .filter_map(|peer| self.get(peer)?.min_rtt)
            .collect();
        if measured.is_empty() {
            return self.eligible_seed_peers(candidates, share_bytes);
        }
        measured.sort_unstable();
        let nearby = measured[(measured.len() - 1) / 4].saturating_mul(3) / 2;
        let nearby = nearby.max(Duration::from_millis(20));

        let mut ordered = candidates.to_vec();
        let quality = |peer: &NodeId| {
            let estimate = self.get(peer).unwrap_or_default();
            let lossy = self.is_degraded(peer);
            let nearby = estimate.min_rtt.is_some_and(|rtt| rtt <= nearby);
            (lossy, !nearby)
        };
        ordered.sort_unstable_by_key(|peer| {
            (
                quality(peer),
                self.seed_time(peer, share_bytes),
                *peer.as_bytes(),
            )
        });
        let clustered = ordered
            .iter()
            .take_while(|peer| quality(peer) == (false, false))
            .count();
        ordered.truncate(clustered.max(target));
        ordered
    }

    /// The pull arrival of one `part_bytes` part from `peer`, or `None` when
    /// committing it would exceed the pull cap
    /// `max(2 parts, 2 × bw × rtt)` (decision-21).
    pub fn arrival_with_room(
        &self,
        peer: &NodeId,
        ahead_bytes: u64,
        part_bytes: u64,
        now: Instant,
    ) -> Option<Arrival> {
        let arrival = self.pull_arrival(peer, ahead_bytes, part_bytes, now);
        arrival
            .has_room(ahead_bytes, part_bytes, part_bytes)
            .then_some(arrival)
    }

    /// Filters the proposer's neighbours to those whose seed arrival for
    /// `share_bytes` (using `rate_out`) is within `SLOW_X` × the median across
    /// `candidates` (decision-19).
    ///
    /// The fastest candidate always passes, because the median is at least the minimum.
    pub fn eligible_seed_peers(&self, candidates: &[NodeId], share_bytes: u64) -> Vec<NodeId> {
        let scored: Vec<(NodeId, u128)> = candidates
            .iter()
            .map(|&peer| (peer, self.seed_time(&peer, share_bytes).as_nanos()))
            .collect();
        let mut durations: Vec<u128> = scored.iter().map(|&(_, ns)| ns).collect();
        let Some(median_ns) = median(&mut durations) else {
            return Vec::new();
        };
        let limit_ns = median_ns.saturating_mul(u128::from(SLOW_X));
        scored
            .into_iter()
            .filter(|&(_, ns)| ns <= limit_ns)
            .map(|(peer, _)| peer)
            .collect()
    }

    /// `(rtt, bandwidth)` for `peer` in `direction`; a missing term falls
    /// back to the median over measured peers.
    fn resolve(&self, peer: &NodeId, direction: PathDirection) -> (Duration, u64) {
        let entry = self.entries.get(peer).copied().unwrap_or_default();
        let rate = match direction {
            PathDirection::Pull => self.bw_in(peer),
            PathDirection::Seed => entry.rate_out,
        };
        (
            entry.min_rtt.unwrap_or(self.medians.rtt),
            rate.unwrap_or(self.median_rate(direction)).max(1),
        )
    }

    fn recompute_medians(&mut self) {
        let defaults = Medians::default();
        // A median of `u64` values fits in `u64`.
        let to_u64 = |v: u128| u64::try_from(v).unwrap_or(u64::MAX);

        let mut scratch = std::mem::take(&mut self.scratch);
        scratch.reserve(self.entries.len().saturating_sub(scratch.capacity()));

        scratch.clear();
        scratch.extend(
            self.entries
                .values()
                .filter_map(|e| e.min_rtt.map(|d| d.as_nanos())),
        );
        let rtt = median(&mut scratch).map_or(defaults.rtt, |ns| Duration::from_nanos(to_u64(ns)));

        scratch.clear();
        scratch.extend(
            self.entries
                .keys()
                .chain(
                    self.samples
                        .keys()
                        .filter(|p| !self.entries.contains_key(*p)),
                )
                .filter_map(|peer| self.bw_in(peer).map(u128::from)),
        );
        let rate_in = median(&mut scratch).map_or(defaults.rate_in, to_u64);

        scratch.clear();
        scratch.extend(
            self.entries
                .values()
                .filter_map(|e| e.rate_out.map(u128::from)),
        );
        let rate_out = median(&mut scratch).map_or(defaults.rate_out, to_u64);

        scratch.clear();
        scratch.extend(
            self.entries
                .values()
                .filter_map(|e| e.loss_ppm.map(u128::from)),
        );
        // A median of `u32` values fits in `u32`.
        let loss_ppm = median(&mut scratch).map_or(defaults.loss_ppm, |ppm| {
            u32::try_from(ppm).unwrap_or(u32::MAX)
        });

        self.scratch = scratch;
        self.medians = Medians {
            rtt,
            rate_in,
            rate_out,
            loss_ppm,
        };
    }
}

/// Bytes that `rate_bps` moves in `duration`, saturating.
pub fn transfer_bytes(duration: Duration, rate_bps: u64) -> u64 {
    let bytes = duration.as_nanos().saturating_mul(u128::from(rate_bps)) / 1_000_000_000;
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

/// Computes `rtt + ceil(bytes / rate_bps)` in nanoseconds without overflow.
pub fn arrival_duration(rtt: Duration, bytes: u64, rate_bps: u64) -> Duration {
    let bw = u128::from(rate_bps.max(1));
    let transfer_ns = u128::from(bytes).saturating_mul(1_000_000_000).div_ceil(bw);
    let total_ns = rtt.as_nanos().saturating_add(transfer_ns);
    Duration::from_nanos(u64::try_from(total_ns).unwrap_or(u64::MAX))
}

fn median(vals: &mut [u128]) -> Option<u128> {
    let len = vals.len();
    if len == 0 {
        return None;
    }
    let mid = len / 2;
    let (lower, &mut hi, _) = vals.select_nth_unstable(mid);
    if len.is_multiple_of(2) {
        let lo = *lower.iter().max()?;
        Some(lo / 2 + hi / 2 + (lo % 2 + hi % 2) / 2)
    } else {
        Some(hi)
    }
}

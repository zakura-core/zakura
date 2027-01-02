use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use zakura_chain::{
    block::{BlockRef, Header},
    parameters::Network,
    serialization::ZcashSerialize,
    work::equihash::Solution,
};
use zakura_state::SemanticallyVerifiedBlock;

use super::PreparedCandidateSource;

const SERVER_MAX_ENTRIES: usize = 24;
// Retained size charges two serialized copies plus indexes for each template.
const SERVER_MAX_BYTES: usize = if zakura_chain::block::MAX_BLOCK_BYTES >= 32_000_000 {
    1024 * 1024 * 1024
} else {
    48 * 1024 * 1024
};
const PROPOSAL_MAX_ENTRIES: usize = 8;
const PROPOSAL_MAX_BYTES: usize = 16 * 1024 * 1024;
const ENTRY_TTL: Duration = Duration::from_secs(10 * 60);

/// A mining candidate's header with the fields a solution sets normalized to fixed values.
///
/// A candidate matches a block when their keys are equal and their transactions are equal, which
/// is exactly when a miner can turn one into the other by solving it. So a match means the stored
/// semantic verification covers the looked-up block.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct CandidateKey(Header);

impl CandidateKey {
    fn of(header: &Header, network: &Network) -> Self {
        let mut header: Header = *header;
        header.time =
            DateTime::<Utc>::from_timestamp(0, 0).expect("the Unix epoch is a valid UTC timestamp");
        header.nonce = [0; 32].into();
        header.solution = Solution::for_proposal_for_network(network);
        Self(header)
    }
}

/// A prepared candidate the verifier can reuse.
pub(super) struct CacheHit {
    /// Who supplied the candidate this hit came from.
    pub source: PreparedCandidateSource,
    /// The semantic verification result for the candidate content.
    pub prepared: Arc<SemanticallyVerifiedBlock>,
}

/// What an insertion did with the candidate it was given.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum InsertOutcome {
    /// The candidate is now cached.
    Inserted,
    /// The partition already holds this candidate content.
    AlreadyPresent,
    /// The candidate alone exceeds its partition's byte budget.
    Oversized,
}

struct Entry {
    key: CandidateKey,
    prepared: Arc<SemanticallyVerifiedBlock>,
    size: usize,
    expires_at: Instant,
}

/// One source's entries, bounded independently of the other source's.
struct Partition {
    source: PreparedCandidateSource,
    max_entries: usize,
    max_bytes: usize,
    entries: VecDeque<Entry>,
    bytes: usize,
}

#[derive(Clone)]
pub(super) struct PreparedCandidateCache(Arc<Mutex<[Partition; 2]>>);

impl Default for PreparedCandidateCache {
    fn default() -> Self {
        Self::with_limits(
            (SERVER_MAX_ENTRIES, SERVER_MAX_BYTES),
            (PROPOSAL_MAX_ENTRIES, PROPOSAL_MAX_BYTES),
        )
    }
}

impl std::fmt::Debug for PreparedCandidateCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let cache = self.lock();
        f.debug_struct("PreparedCandidateCache")
            .field("server_entries", &cache[0].entries.len())
            .field("server_bytes", &cache[0].bytes)
            .field("proposal_entries", &cache[1].entries.len())
            .field("proposal_bytes", &cache[1].bytes)
            .finish()
    }
}

impl PreparedCandidateCache {
    fn with_limits(server: (usize, usize), proposals: (usize, usize)) -> Self {
        // The array order is the lookup order: a candidate the server prepared authorizes relay,
        // so it must win over the same content proposed by a client.
        Self(Arc::new(Mutex::new([
            Partition::new(PreparedCandidateSource::ServerTemplate, server),
            Partition::new(PreparedCandidateSource::ClientProposal, proposals),
        ])))
    }

    fn lock(&self) -> MutexGuard<'_, [Partition; 2]> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Returns the prepared verification for `block`'s content, if some source prepared it.
    pub(super) fn lookup(&self, block: &BlockRef, network: &Network) -> Option<CacheHit> {
        let key = CandidateKey::of(block.header(), network);
        let mut cache = self.lock();
        cache.iter_mut().for_each(Partition::prune_expired);
        let hit = cache.iter().find_map(|partition| {
            partition.get(&key, block).map(|entry| CacheHit {
                source: partition.source,
                prepared: Arc::clone(&entry.prepared),
            })
        });

        metrics::counter!(if hit.is_some() {
            "mining.prepared_cache.hits"
        } else {
            "mining.prepared_cache.misses"
        })
        .increment(1);
        hit
    }

    /// Reuses and refreshes a server candidate with identical immutable content.
    pub(super) fn reuse_server_candidate(&self, block: &BlockRef, network: &Network) -> bool {
        let key = CandidateKey::of(block.header(), network);
        let mut cache = self.lock();
        let partition = &mut cache[PreparedCandidateSource::ServerTemplate.index()];
        partition.prune_expired();
        let Some(index) = partition.position(&key, block) else {
            return false;
        };
        let mut entry = partition
            .entries
            .remove(index)
            .expect("the matching entry exists under the same cache lock");
        entry.expires_at = Instant::now() + ENTRY_TTL;
        partition.entries.push_back(entry);
        metrics::counter!("mining.prepared_cache.reuses").increment(1);
        true
    }

    /// Stores `prepared` in `source`'s partition.
    pub(super) fn insert(
        &self,
        source: PreparedCandidateSource,
        mut prepared: SemanticallyVerifiedBlock,
        network: &Network,
    ) -> InsertOutcome {
        // The cache excludes parent scripts from its byte budget. A cache
        // hit can read the inputs again during contextual validation.
        prepared.parent_utxos = Arc::default();
        let key = CandidateKey::of(prepared.block.header(), network);
        let size = retained_size(&prepared);
        let mut cache = self.lock();
        let partition = &mut cache[source.index()];
        partition.prune_expired();

        if size > partition.max_bytes {
            return InsertOutcome::Oversized;
        }
        if partition.get(&key, &prepared.block).is_some() {
            return InsertOutcome::AlreadyPresent;
        }

        let evicted = partition.make_room(size);
        if evicted > 0 {
            metrics::counter!(
                "mining.prepared_cache.evictions",
                "source" => source.metric_label()
            )
            .increment(evicted);
        }
        partition.push(Entry {
            key,
            prepared: Arc::new(prepared),
            size,
            expires_at: Instant::now() + ENTRY_TTL,
        });

        InsertOutcome::Inserted
    }
}

impl Partition {
    fn new(source: PreparedCandidateSource, (max_entries, max_bytes): (usize, usize)) -> Self {
        Self {
            source,
            max_entries,
            max_bytes,
            entries: VecDeque::new(),
            bytes: 0,
        }
    }

    /// The index of the entry for `block`, whose candidate key is `key`.
    ///
    /// Bodies are compared only for entries with an equal key, which a block shares with at
    /// most the candidates it was solved from.
    fn position(&self, key: &CandidateKey, block: &BlockRef) -> Option<usize> {
        self.entries.iter().position(|entry| {
            entry.key == *key
                && entry
                    .prepared
                    .block
                    .view()
                    .transactions()
                    .eq(block.transactions())
        })
    }

    fn get(&self, key: &CandidateKey, block: &BlockRef) -> Option<&Entry> {
        self.position(key, block).map(|index| &self.entries[index])
    }

    fn prune_expired(&mut self) {
        let now = Instant::now();
        while self
            .entries
            .front()
            .is_some_and(|entry| entry.expires_at <= now)
        {
            self.pop_oldest();
        }
    }

    /// Evicts oldest-first until `size` fits within both bounds, returning how many entries went.
    fn make_room(&mut self, size: usize) -> u64 {
        let mut evicted = 0;
        while self.entries.len() >= self.max_entries
            || self.bytes.saturating_add(size) > self.max_bytes
        {
            if self.pop_oldest().is_none() {
                break;
            }
            evicted += 1;
        }
        evicted
    }

    fn pop_oldest(&mut self) -> Option<Entry> {
        let entry = self.entries.pop_front()?;
        self.bytes = self.bytes.saturating_sub(entry.size);
        Some(entry)
    }

    fn push(&mut self, entry: Entry) {
        self.bytes = self.bytes.saturating_add(entry.size);
        self.entries.push_back(entry);
    }
}

impl PreparedCandidateSource {
    /// This source's partition index, which is also the lookup order.
    fn index(self) -> usize {
        match self {
            Self::ServerTemplate | Self::SpeculativeTemplate => 0,
            Self::ClientProposal => 1,
        }
    }

    fn metric_label(self) -> &'static str {
        match self {
            Self::ServerTemplate | Self::SpeculativeTemplate => "server_template",
            Self::ClientProposal => "client_proposal",
        }
    }
}

fn retained_size(prepared: &SemanticallyVerifiedBlock) -> usize {
    // Charge two serialized copies for the decoded block and its cloned output scripts. Add the
    // derived map's allocated buckets and the transaction-hash array. This conservative cost
    // prevents output-heavy proposals from bypassing the byte budget.
    prepared
        .block
        .zcash_serialized_size()
        .saturating_mul(2)
        .saturating_add(
            prepared.new_outputs.capacity().saturating_mul(
                std::mem::size_of::<zakura_chain::transparent::OutPoint>()
                    .saturating_add(std::mem::size_of::<zakura_chain::transparent::OrderedUtxo>())
                    .saturating_add(1),
            ),
        )
        .saturating_add(
            prepared
                .transaction_hashes
                .len()
                .saturating_mul(std::mem::size_of::<zakura_chain::transaction::Hash>()),
        )
        .saturating_add(std::mem::size_of::<Entry>())
}

#[cfg(test)]
mod tests {
    use super::*;
    use zakura_chain::{
        block::{Block, Hash},
        serialization::ZcashDeserialize,
        work::difficulty::INVALID_COMPACT_DIFFICULTY,
    };

    fn test_block() -> Block {
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis test vector is valid")
    }

    fn distinct_block(index: u8) -> Block {
        let mut block = test_block();
        Arc::make_mut(&mut block.header).previous_block_hash = Hash([index; 32]);
        block
    }

    fn insert(
        cache: &PreparedCandidateCache,
        block: &Block,
        source: PreparedCandidateSource,
        network: &Network,
    ) -> InsertOutcome {
        cache.insert(
            source,
            SemanticallyVerifiedBlock::from(Arc::new(block.clone())),
            network,
        )
    }

    #[test]
    fn cached_candidates_release_parent_inputs() {
        let cache = PreparedCandidateCache::default();
        let prepared = SemanticallyVerifiedBlock::from(Arc::new(test_block()));
        let inputs = Arc::downgrade(&prepared.parent_utxos);
        assert_eq!(
            cache.insert(
                PreparedCandidateSource::ServerTemplate,
                prepared,
                &Network::Mainnet
            ),
            InsertOutcome::Inserted
        );
        assert!(inputs.upgrade().is_none());
    }

    /// An owned block matches the candidate its shared copy prepared, and the lookup borrows it
    /// without changing its decoded-memory charge.
    #[test]
    fn owned_blocks_match_their_shared_candidates() {
        use zakura_node_services::block_memory::{Admission, DecodedBlockPool};

        let network = Network::Mainnet;
        for bytes in [
            &zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..],
            &zakura_test::vectors::BLOCK_MAINNET_347499_BYTES[..],
            &zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES[..],
        ] {
            let block = Block::zcash_deserialize(bytes).unwrap();
            let cache = PreparedCandidateCache::default();
            assert_eq!(
                insert(
                    &cache,
                    &block,
                    PreparedCandidateSource::ServerTemplate,
                    &network
                ),
                InsertOutcome::Inserted
            );

            // Admission refuses payloads that share allocations, so decode an unshared copy.
            let unshared = Block::zcash_deserialize(bytes).unwrap();
            let charge = unshared.attributed_memory_size_bytes();
            let pool = DecodedBlockPool::for_pipeline(std::num::NonZeroU64::MAX, charge);
            let owned = pool.try_admit(unshared, Admission::WithinLimit).unwrap();
            assert!(cache.lookup(&owned, &network).is_some());
            assert_eq!(pool.reserved_bytes(), charge);
            drop(owned);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    #[test]
    fn solved_header_fields_reuse_prepared_candidate() {
        let network = Network::Mainnet;
        let original = test_block();
        let cache = PreparedCandidateCache::default();
        insert(
            &cache,
            &original,
            PreparedCandidateSource::ServerTemplate,
            &network,
        );

        let mut solved = original;
        let header = Arc::make_mut(&mut solved.header);
        header.nonce = [7; 32].into();
        header.solution = Solution::for_proposal_for_network(&network);
        header.time += chrono::Duration::seconds(1);

        assert!(cache.lookup(&solved, &network).is_some());
    }

    #[test]
    fn immutable_candidate_changes_miss_the_cache() {
        let network = Network::Mainnet;
        let original = test_block();
        let cache = PreparedCandidateCache::default();
        insert(
            &cache,
            &original,
            PreparedCandidateSource::ServerTemplate,
            &network,
        );

        let mut changed_parent = original.clone();
        Arc::make_mut(&mut changed_parent.header).previous_block_hash = Hash([1; 32]);
        assert!(cache.lookup(&changed_parent, &network).is_none());

        let mut changed_header = original.clone();
        Arc::make_mut(&mut changed_header.header).version ^= 1;
        assert!(cache.lookup(&changed_header, &network).is_none());

        let mut changed_commitment = original.clone();
        Arc::make_mut(&mut changed_commitment.header).commitment_bytes[0] ^= 1;
        assert!(cache.lookup(&changed_commitment, &network).is_none());

        let mut changed_difficulty = original.clone();
        Arc::make_mut(&mut changed_difficulty.header).difficulty_threshold =
            INVALID_COMPACT_DIFFICULTY;
        assert!(cache.lookup(&changed_difficulty, &network).is_none());

        let mut changed_merkle_root = original.clone();
        Arc::make_mut(&mut changed_merkle_root.header).merkle_root.0[0] ^= 1;
        assert!(cache.lookup(&changed_merkle_root, &network).is_none());

        let mut changed_transactions = original;
        changed_transactions
            .transactions
            .push(changed_transactions.transactions[0].clone());
        assert!(cache.lookup(&changed_transactions, &network).is_none());
    }

    /// Filling one partition past its entry bound must not evict the other partition's entries.
    fn partition_eviction_is_independent(filled: PreparedCandidateSource) {
        let network = Network::Mainnet;
        let cache = PreparedCandidateCache::default();
        let other = match filled {
            PreparedCandidateSource::ServerTemplate
            | PreparedCandidateSource::SpeculativeTemplate => {
                PreparedCandidateSource::ClientProposal
            }
            PreparedCandidateSource::ClientProposal => PreparedCandidateSource::ServerTemplate,
        };
        let max_entries = cache.lock()[filled.index()].max_entries;

        let retained = distinct_block(100);
        insert(&cache, &retained, other, &network);

        let candidates: Vec<_> = (0..=max_entries)
            .map(|index| distinct_block(u8::try_from(index).expect("the bounds fit in a byte")))
            .collect();
        for candidate in &candidates {
            insert(&cache, candidate, filled, &network);
        }

        assert!(
            cache.lookup(&candidates[0], &network).is_none(),
            "the oldest entry of a full partition is evicted",
        );
        assert!(cache.lookup(&candidates[1], &network).is_some());
        assert!(
            cache.lookup(&retained, &network).is_some(),
            "the other partition keeps its entry",
        );

        let cache = cache.lock();
        assert_eq!(cache[filled.index()].entries.len(), max_entries);
        assert_eq!(cache[other.index()].entries.len(), 1);
        for partition in cache.iter() {
            assert!(partition.bytes <= partition.max_bytes);
        }
    }

    #[test]
    fn proposal_eviction_does_not_evict_server_candidates() {
        partition_eviction_is_independent(PreparedCandidateSource::ClientProposal);
    }

    #[test]
    fn server_eviction_does_not_evict_proposals() {
        partition_eviction_is_independent(PreparedCandidateSource::ServerTemplate);
    }

    #[test]
    fn duplicate_content_is_not_reinserted() {
        let network = Network::Mainnet;
        let cache = PreparedCandidateCache::default();
        let candidate = test_block();

        assert_eq!(
            insert(
                &cache,
                &candidate,
                PreparedCandidateSource::ServerTemplate,
                &network
            ),
            InsertOutcome::Inserted
        );
        assert_eq!(
            insert(
                &cache,
                &candidate,
                PreparedCandidateSource::ServerTemplate,
                &network
            ),
            InsertOutcome::AlreadyPresent
        );
        assert_eq!(cache.lock()[0].entries.len(), 1);
    }

    /// The same content prepared by both sources is served from the server partition.
    #[test]
    fn a_server_candidate_wins_a_content_lookup() {
        let network = Network::Mainnet;
        let cache = PreparedCandidateCache::default();
        let candidate = test_block();
        insert(
            &cache,
            &candidate,
            PreparedCandidateSource::ClientProposal,
            &network,
        );
        insert(
            &cache,
            &candidate,
            PreparedCandidateSource::ServerTemplate,
            &network,
        );

        assert_eq!(
            cache
                .lookup(&candidate, &network)
                .expect("both partitions hold the content")
                .source,
            PreparedCandidateSource::ServerTemplate
        );
    }

    #[test]
    fn oversized_entries_are_refused() {
        let network = Network::Mainnet;
        let cache = PreparedCandidateCache::with_limits((24, 1), (8, 1));
        let candidate = test_block();

        assert_eq!(
            insert(
                &cache,
                &candidate,
                PreparedCandidateSource::ServerTemplate,
                &network
            ),
            InsertOutcome::Oversized
        );
        assert_eq!(
            insert(
                &cache,
                &candidate,
                PreparedCandidateSource::ClientProposal,
                &network
            ),
            InsertOutcome::Oversized
        );

        let cache = cache.lock();
        for partition in cache.iter() {
            assert!(partition.entries.is_empty());
            assert_eq!(partition.bytes, 0);
        }
    }
}

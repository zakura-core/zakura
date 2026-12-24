//! Bounded work-ID lookup for reconstructing compact mined-block submissions, and for decoding
//! full submissions of retained candidates without parsing their transactions again.
//!
//! Entries retain block content only. Resolving a work ID does not establish validity or relay
//! authorization; the reconstructed block still goes through the consensus verifier.

use chrono::{DateTime, Utc};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    mem::size_of,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use zakura_chain::{
    block::{Block, Header, MAX_BLOCK_BYTES},
    parameters::Network,
    serialization::{CompactSize64, ZcashDeserialize, ZcashSerialize},
};
use zakura_consensus::PreparedCandidateSource;

use super::BlockTemplateResponse;

const SERVER_MAX_ENTRIES: usize = 24;
const SERVER_MAX_WORK_IDS: usize = 3_072;
const SERVER_MAX_BYTES: usize = server_max_bytes(MAX_BLOCK_BYTES);
const PROPOSAL_MAX_ENTRIES: usize = 8;
const PROPOSAL_MAX_WORK_IDS: usize = 1_024;
const PROPOSAL_MAX_BYTES: usize = 16 * 1024 * 1024;
const ENTRY_TTL: Duration = Duration::from_secs(10 * 60);

type EntryId = u64;

/// The server templates' byte bound for a block size cap of `max_block_bytes`.
///
/// The bound holds 48 MiB at the 2 MB [`MAX_BLOCK_BYTES`]. A larger cap gets
/// 32 MiB per MB, so the bound keeps at least as many templates if
/// `MAX_BLOCK_BYTES` grows. A miner can solve a template
/// many refreshes old, and the resolver cannot rebuild the compact
/// submission of an evicted template.
const fn server_max_bytes(max_block_bytes: u64) -> usize {
    const MIB: u64 = 1024 * 1024;
    let bytes = if max_block_bytes <= 2_000_000 {
        48 * MIB
    } else {
        max_block_bytes.div_ceil(1_000_000).saturating_mul(32 * MIB)
    };
    // Widening usize to u64 is lossless on supported targets.
    if bytes > usize::MAX as u64 {
        usize::MAX
    } else {
        // The check above keeps `bytes` within usize, so the cast is lossless.
        bytes as usize
    }
}

/// Resolves compact submissions using canonical blocks and independently bounded work-ID aliases.
#[derive(Clone, Default)]
pub(crate) struct PreparedCandidateResolver(Arc<Mutex<CacheInner>>);

impl std::fmt::Debug for PreparedCandidateResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.lock();
        f.debug_struct("PreparedCandidateResolver")
            .field("server_entries", &inner.server.entries.len())
            .field("server_work_ids", &inner.server.work_ids.len())
            .field("server_bytes", &inner.server.bytes)
            .field("proposal_entries", &inner.proposals.entries.len())
            .field("proposal_work_ids", &inner.proposals.work_ids.len())
            .field("proposal_bytes", &inner.proposals.bytes)
            .finish()
    }
}

/// Why a compact submission could not be reconstructed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum ResolvePreparedCandidateError {
    /// The cache no longer contains the supplied `workid`.
    #[error("the prepared candidate is no longer available")]
    StaleWork,

    /// The solved header changed a field that compact submission must preserve.
    #[error("the solved header does not match the prepared candidate")]
    CandidateMismatch,
}

/// A solved header with the transactions selected by its work ID.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ResolvedCandidate {
    pub(crate) block: Arc<Block>,
    /// Canonical bytes from the same server template as the block's transactions.
    pub(crate) server_transaction_bytes: Option<Arc<[u8]>>,
    /// The solved header keeps the time its work ID was prepared with. Preparation checked that
    /// header against its parent's median-time-past and difficulty rules, so on the same parent
    /// only the nonce and Equihash solution are new. A changed time can break those rules.
    pub(crate) keeps_prepared_time: bool,
}

struct PendingTemplate {
    work_id: String,
    block: Arc<Block>,
    size: usize,
    expires_at: Instant,
}

struct CacheInner {
    pending: VecDeque<PendingTemplate>,
    server: Partition,
    proposals: Partition,
}

impl Default for CacheInner {
    fn default() -> Self {
        Self {
            pending: VecDeque::new(),
            server: Partition::new(PartitionLimits {
                max_entries: SERVER_MAX_ENTRIES,
                max_work_ids: SERVER_MAX_WORK_IDS,
                max_bytes: SERVER_MAX_BYTES * 3 / 4,
            }),
            proposals: Partition::new(PartitionLimits {
                max_entries: PROPOSAL_MAX_ENTRIES,
                max_work_ids: PROPOSAL_MAX_WORK_IDS,
                max_bytes: PROPOSAL_MAX_BYTES,
            }),
        }
    }
}

#[derive(Clone, Copy)]
struct PartitionLimits {
    max_entries: usize,
    max_work_ids: usize,
    max_bytes: usize,
}

struct Partition {
    limits: PartitionLimits,
    entries: VecDeque<Entry>,
    work_ids: HashMap<String, WorkIdAlias>,
    work_id_order: VecDeque<String>,
    bytes: usize,
    next_entry_id: EntryId,
}

struct Entry {
    id: EntryId,
    block: Arc<Block>,
    /// The serialized transaction list of `block`, including its count, as a submitted block
    /// carries it after the header.
    transaction_bytes: Arc<[u8]>,
    size: usize,
    expires_at: Instant,
}

struct WorkIdAlias {
    entry_id: EntryId,
    /// The header time of the candidate prepared under this work ID. Equivalent candidates
    /// share one entry, and their times can differ.
    prepared_time: DateTime<Utc>,
    size: usize,
    expires_at: Instant,
}

impl PreparedCandidateResolver {
    fn lock(&self) -> MutexGuard<'_, CacheInner> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The worker can skip a template while a miner still solves it. Keep its
    /// body without granting any of the privileges of a prepared candidate.
    pub(crate) fn remember_template(&self, work_id: &str, block: Arc<Block>) {
        let size = usize::try_from(block.attributed_memory_size_bytes())
            .unwrap_or(usize::MAX)
            .saturating_add(size_of::<PendingTemplate>())
            .saturating_add(work_id.len());
        let now = Instant::now();
        let mut inner = self.lock();
        inner.prune_expired(now);
        if size > inner.server.limits.max_bytes / 3
            || inner.pending.iter().any(|item| item.work_id == work_id)
            || inner.find_work_id(work_id).is_some()
        {
            return;
        }
        inner.pending.push_back(PendingTemplate {
            work_id: work_id.to_owned(),
            block,
            size,
            expires_at: now + ENTRY_TTL,
        });
        inner.trim_pending();
    }

    pub(crate) fn resolve_pending(
        &self,
        work_id: &str,
        header: Header,
    ) -> Result<ResolvedCandidate, ResolvePreparedCandidateError> {
        let inner = self.lock();
        let item = inner
            .pending
            .iter()
            .find(|item| item.work_id == work_id && item.expires_at > Instant::now())
            .ok_or(ResolvePreparedCandidateError::StaleWork)?;
        if !preserved_header_fields_match(&item.block.header, &header) {
            return Err(ResolvePreparedCandidateError::CandidateMismatch);
        }
        Ok(ResolvedCandidate {
            block: Arc::new(Block {
                header: Arc::new(header),
                transactions: item.block.transactions.clone(),
            }),
            server_transaction_bytes: None,
            keeps_prepared_time: false,
        })
    }

    /// Retains a candidate and its work ID without deriving consensus verification state.
    ///
    /// Equivalent candidates share one block within each source. An existing alias cannot be
    /// rebound, except that a server template takes precedence over a client proposal. Comparing
    /// the bounded candidate set directly avoids serializing or retaining another block copy.
    pub(crate) fn insert(
        &self,
        block: Arc<Block>,
        work_id: &str,
        source: PreparedCandidateSource,
        network: &Network,
    ) {
        let transaction_bytes = serialized_transactions(&block);
        self.insert_with_serialized_transactions(
            block,
            transaction_bytes,
            work_id,
            source,
            network,
        );
    }

    /// Like [`Self::insert`], using pre-serialized transaction list bytes (e.g. assembled from
    /// [`BlockTemplateResponse`]) so large server templates avoid re-serializing every transaction.
    pub(crate) fn insert_with_serialized_transactions(
        &self,
        block: Arc<Block>,
        transaction_bytes: Arc<[u8]>,
        work_id: &str,
        source: PreparedCandidateSource,
        _network: &Network,
    ) {
        let size = candidate_size_with_len(&block, transaction_bytes.len());
        let prepared_time = block.header.time;
        let alias_size = work_id_alias_size(work_id);
        let now = Instant::now();
        let mut inner = self.lock();
        inner.prune_expired(now);

        if source == PreparedCandidateSource::ClientProposal
            && inner.pending.iter().any(|item| item.work_id == work_id)
        {
            return;
        }
        let limits = inner.partition(source).limits;
        if limits.max_entries == 0
            || limits.max_work_ids == 0
            || size.saturating_add(alias_size) > limits.max_bytes
        {
            return;
        }

        let reclaim_proposal = if let Some((existing_source, _)) = inner.find_work_id(work_id) {
            let server_reclaims_proposal = source == PreparedCandidateSource::ServerTemplate
                && existing_source == PreparedCandidateSource::ClientProposal;
            if !server_reclaims_proposal {
                return;
            }
            true
        } else {
            false
        };

        let existing_entry = inner
            .partition(source)
            .entries
            .iter()
            .find(|entry| candidates_match(&entry.block, &block))
            .map(|entry| (entry.id, entry.size));
        // Equivalent blocks can have different allocation capacities. Check the retained block
        // before removing a proposal alias that a successful server insertion will replace.
        if existing_entry
            .is_some_and(|(_, size)| size.saturating_add(alias_size) > limits.max_bytes)
        {
            return;
        }
        if reclaim_proposal {
            inner.proposals.remove_work_id(work_id);
        }

        let partition = inner.partition(source);
        let entry_id = if let Some((entry_id, _)) = existing_entry {
            partition.touch_candidate(entry_id, now);
            entry_id
        } else {
            let Some(entry_id) =
                partition.insert_candidate(block, transaction_bytes, size, alias_size, now)
            else {
                return;
            };
            entry_id
        };
        partition.insert_work_id(work_id, entry_id, prepared_time, now);
        if source == PreparedCandidateSource::ServerTemplate {
            inner.pending.retain(|item| item.work_id != work_id);
        }
    }

    /// Reconstructs a block while allowing changes only to time, nonce, and Equihash solution.
    pub(crate) fn resolve(
        &self,
        work_id: &str,
        solved_header: Header,
    ) -> Result<ResolvedCandidate, ResolvePreparedCandidateError> {
        let mut inner = self.lock();
        inner.prune_expired(Instant::now());
        let (source, entry) = inner
            .find_work_id(work_id)
            .ok_or(ResolvePreparedCandidateError::StaleWork)?;
        if !preserved_header_fields_match(&entry.block.header, &solved_header) {
            return Err(ResolvePreparedCandidateError::CandidateMismatch);
        }
        let partition = match source {
            PreparedCandidateSource::ServerTemplate => &inner.server,
            PreparedCandidateSource::ClientProposal => &inner.proposals,
        };
        let keeps_prepared_time = partition
            .work_ids
            .get(work_id)
            .is_some_and(|alias| alias.prepared_time == solved_header.time);
        Ok(ResolvedCandidate {
            keeps_prepared_time,
            block: Arc::new(Block {
                header: Arc::new(solved_header),
                transactions: entry.block.transactions.clone(),
            }),
            server_transaction_bytes: (source == PreparedCandidateSource::ServerTemplate)
                .then(|| entry.transaction_bytes.clone()),
        })
    }
}

impl PreparedCandidateResolver {
    /// Retains a validated candidate that has no work ID, so a full submission of it can reuse
    /// its parsed transactions. It can evict only candidates without live work IDs; if those cannot
    /// make enough room, the new candidate is not retained.
    pub(crate) fn retain(&self, block: Arc<Block>, source: PreparedCandidateSource) {
        let transaction_bytes = serialized_transactions(&block);
        let size = candidate_size_with_len(&block, transaction_bytes.len());
        let now = Instant::now();
        let mut inner = self.lock();
        inner.prune_expired(now);
        let partition = inner.partition(source);
        if partition.limits.max_entries == 0 || size > partition.limits.max_bytes {
            return;
        }
        let existing = partition
            .entries
            .iter()
            .find(|entry| candidates_match(&entry.block, &block))
            .map(|entry| entry.id);
        match existing {
            Some(entry_id) => partition.touch_candidate(entry_id, now),
            None => {
                partition.insert_candidate(block, transaction_bytes, size, 0, now);
            }
        }
    }

    /// Decodes a submitted block whose transactions are byte-for-byte those of a retained
    /// candidate with the same preserved header fields, sharing that candidate's parsed
    /// transactions. Returns `None` for oversized submissions or any other bytes, which the caller
    /// parses in full.
    ///
    /// The result equals what parsing `bytes` would give: the header is parsed from them, and
    /// parsing the identical transaction bytes gives the candidate's transactions.
    pub(crate) fn decode_submitted(&self, bytes: &[u8]) -> Option<Arc<Block>> {
        // Apply the size limit that the bounded parser applies to every other submission, even
        // when the solution grew since preparation.
        if u64::try_from(bytes.len()).ok()? > MAX_BLOCK_BYTES {
            return None;
        }
        let mut transaction_bytes = bytes;
        let header = Header::zcash_deserialize(&mut transaction_bytes).ok()?;
        let inner = self.lock();
        let transactions = [&inner.server, &inner.proposals]
            .into_iter()
            .flat_map(|partition| &partition.entries)
            .find(|entry| {
                preserved_header_fields_match(&entry.block.header, &header)
                    && *entry.transaction_bytes == *transaction_bytes
            })?
            .block
            .transactions
            .clone();
        Some(Arc::new(Block {
            header: Arc::new(header),
            transactions,
        }))
    }
}

impl CacheInner {
    fn trim_pending(&mut self) {
        while self.pending.len() > self.server.limits.max_entries
            || self.pending.iter().map(|item| item.size).sum::<usize>()
                > self.server.limits.max_bytes / 3
        {
            self.pending.pop_front();
        }
    }

    fn prune_expired(&mut self, now: Instant) {
        self.pending.retain(|item| item.expires_at > now);
        self.server.prune_expired(now);
        self.proposals.prune_expired(now);
    }

    fn partition(&mut self, source: PreparedCandidateSource) -> &mut Partition {
        match source {
            PreparedCandidateSource::ServerTemplate => &mut self.server,
            PreparedCandidateSource::ClientProposal => &mut self.proposals,
        }
    }

    fn find_work_id(&self, work_id: &str) -> Option<(PreparedCandidateSource, &Entry)> {
        self.server
            .entry_for_work_id(work_id)
            .map(|entry| (PreparedCandidateSource::ServerTemplate, entry))
            .or_else(|| {
                self.proposals
                    .entry_for_work_id(work_id)
                    .map(|entry| (PreparedCandidateSource::ClientProposal, entry))
            })
    }
}

impl Partition {
    fn new(limits: PartitionLimits) -> Self {
        Self {
            limits,
            entries: VecDeque::new(),
            work_ids: HashMap::new(),
            work_id_order: VecDeque::new(),
            bytes: 0,
            next_entry_id: 0,
        }
    }

    fn entry_for_work_id(&self, work_id: &str) -> Option<&Entry> {
        let entry_id = self.work_ids.get(work_id)?.entry_id;
        self.entries.iter().find(|entry| entry.id == entry_id)
    }

    fn prune_expired(&mut self, now: Instant) {
        let expired_entries: Vec<_> = self
            .entries
            .iter()
            .filter(|entry| entry.expires_at <= now)
            .map(|entry| entry.id)
            .collect();
        for entry_id in expired_entries {
            self.remove_entry(entry_id);
        }
        let expired_work_ids: Vec<_> = self
            .work_ids
            .iter()
            .filter(|(_, alias)| alias.expires_at <= now)
            .map(|(work_id, _)| work_id.clone())
            .collect();
        for work_id in expired_work_ids {
            self.remove_work_id(&work_id);
        }
    }

    fn insert_candidate(
        &mut self,
        block: Arc<Block>,
        transaction_bytes: Arc<[u8]>,
        size: usize,
        alias_size: usize,
        now: Instant,
    ) -> Option<EntryId> {
        // Reserve the alias together with the block so an insertion cannot strand a new block
        // with no room for the work ID that makes it usable.
        let required = size.saturating_add(alias_size);
        while self.entries.len() >= self.limits.max_entries
            || self.bytes.saturating_add(required) > self.limits.max_bytes
        {
            // Without an alias reservation, caching is optional and must preserve active work.
            let entry_id = self
                .entries
                .iter()
                .find(|entry| {
                    alias_size != 0
                        || !self
                            .work_ids
                            .values()
                            .any(|alias| alias.entry_id == entry.id)
                })?
                .id;
            self.remove_entry(entry_id);
        }
        let id = self.next_entry_id;
        self.next_entry_id = self.next_entry_id.wrapping_add(1);
        self.bytes = self.bytes.saturating_add(size);
        self.entries.push_back(Entry {
            id,
            block,
            transaction_bytes,
            size,
            expires_at: now + ENTRY_TTL,
        });
        Some(id)
    }

    fn touch_candidate(&mut self, entry_id: EntryId, now: Instant) {
        let index = self
            .entries
            .iter()
            .position(|entry| entry.id == entry_id)
            .expect("the matching candidate is still in this locked partition");
        let mut entry = self
            .entries
            .remove(index)
            .expect("the index came from the same candidate deque");
        entry.expires_at = now + ENTRY_TTL;
        self.entries.push_back(entry);
    }

    fn insert_work_id(
        &mut self,
        work_id: &str,
        entry_id: EntryId,
        prepared_time: DateTime<Utc>,
        now: Instant,
    ) {
        let size = work_id_alias_size(work_id);
        while self.work_ids.len() >= self.limits.max_work_ids
            || self.bytes.saturating_add(size) > self.limits.max_bytes
        {
            if let Some(oldest) = self.work_id_order.front().cloned() {
                self.remove_work_id(&oldest);
            } else if let Some(other_id) = self
                .entries
                .iter()
                .find(|entry| entry.id != entry_id)
                .map(|entry| entry.id)
            {
                self.remove_entry(other_id);
            } else {
                // The caller checks that this candidate and alias fit together.
                return;
            }
        }
        self.bytes = self.bytes.saturating_add(size);
        self.work_id_order.push_back(work_id.to_owned());
        self.work_ids.insert(
            work_id.to_owned(),
            WorkIdAlias {
                entry_id,
                prepared_time,
                size,
                expires_at: now + ENTRY_TTL,
            },
        );
    }

    fn remove_entry(&mut self, entry_id: EntryId) {
        let Some(index) = self.entries.iter().position(|entry| entry.id == entry_id) else {
            return;
        };
        let entry = self
            .entries
            .remove(index)
            .expect("the index came from the same candidate deque");
        self.bytes = self.bytes.saturating_sub(entry.size);
        let work_ids: HashSet<_> = self
            .work_ids
            .iter()
            .filter(|(_, alias)| alias.entry_id == entry_id)
            .map(|(work_id, _)| work_id.clone())
            .collect();
        for work_id in &work_ids {
            if let Some(alias) = self.work_ids.remove(work_id) {
                self.bytes = self.bytes.saturating_sub(alias.size);
            }
        }
        self.work_id_order
            .retain(|work_id| !work_ids.contains(work_id));
    }

    fn remove_work_id(&mut self, work_id: &str) {
        let Some(alias) = self.work_ids.remove(work_id) else {
            return;
        };
        self.bytes = self.bytes.saturating_sub(alias.size);
        if let Some(index) = self
            .work_id_order
            .iter()
            .position(|candidate| candidate == work_id)
        {
            self.work_id_order.remove(index);
        }
    }
}

fn candidates_match(cached: &Block, submitted: &Block) -> bool {
    preserved_header_fields_match(&cached.header, &submitted.header)
        && cached.transactions == submitted.transactions
}

fn preserved_header_fields_match(cached: &Header, submitted: &Header) -> bool {
    cached.version == submitted.version
        && cached.previous_block_hash == submitted.previous_block_hash
        && cached.merkle_root == submitted.merkle_root
        && cached.commitment_bytes == submitted.commitment_bytes
        && cached.difficulty_threshold == submitted.difficulty_threshold
}

/// The serialized transaction list of `block`, as a submitted block carries it after the header.
fn serialized_transactions(block: &Block) -> Arc<[u8]> {
    block
        .transactions
        .zcash_serialize_to_vec()
        .expect("serialization to memory cannot fail")
        .into()
}

/// Assembles the serialized transaction list directly from a [`BlockTemplateResponse`]'s
/// already-serialized coinbase and mempool transactions, matching `block.transactions.zcash_serialize_to_vec()`
/// byte-for-byte without re-serializing every transaction.
pub(crate) fn serialized_transactions_from_template(template: &BlockTemplateResponse) -> Arc<[u8]> {
    let tx_count = 1 + template.transactions.len();
    let body_bytes: usize = template.coinbase_txn.data.as_ref().len()
        + template
            .transactions
            .iter()
            .map(|tx| tx.data.as_ref().len())
            .sum::<usize>();
    let mut bytes = Vec::with_capacity(9 + body_bytes);
    CompactSize64::from(u64::try_from(tx_count).expect("transaction count fits in u64"))
        .zcash_serialize(&mut bytes)
        .expect("writing to Vec cannot fail");
    bytes.extend_from_slice(template.coinbase_txn.data.as_ref());
    for tx in &template.transactions {
        bytes.extend_from_slice(tx.data.as_ref());
    }
    bytes.into()
}

/// The memory an entry for `block` retains: the parsed block and its serialized transactions.
#[cfg(test)]
fn candidate_size(block: &Block) -> usize {
    candidate_size_with_len(block, block.transactions.zcash_serialized_size())
}

fn candidate_size_with_len(block: &Block, serialized_txs_len: usize) -> usize {
    size_of::<Entry>()
        .saturating_add(usize::try_from(block.attributed_memory_size_bytes()).unwrap_or(usize::MAX))
        .saturating_add(serialized_txs_len)
}

fn work_id_alias_size(work_id: &str) -> usize {
    size_of::<WorkIdAlias>()
        .saturating_add(size_of::<String>().saturating_mul(2))
        .saturating_add(work_id.len().saturating_mul(2))
}

#[cfg(test)]
mod tests {
    use super::*;
    use zakura_chain::{
        block::Hash,
        serialization::ZcashDeserialize,
        work::{difficulty::INVALID_COMPACT_DIFFICULTY, equihash::Solution},
    };
    use PreparedCandidateSource::{ClientProposal, ServerTemplate};
    use ResolvePreparedCandidateError::{CandidateMismatch, StaleWork};

    fn test_block() -> Arc<Block> {
        Arc::new(
            Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
                .expect("the genesis test vector is valid"),
        )
    }

    fn distinct_block(index: usize) -> Arc<Block> {
        let mut block = test_block();
        Arc::make_mut(&mut Arc::make_mut(&mut block).header).previous_block_hash =
            Hash([u8::try_from(index).expect("test indices fit in a byte"); 32]);
        block
    }

    fn insert(
        cache: &PreparedCandidateResolver,
        block: &Arc<Block>,
        work_id: &str,
        source: PreparedCandidateSource,
    ) {
        cache.insert(block.clone(), work_id, source, &Network::Mainnet);
    }

    fn with_limits(limits: PartitionLimits) -> PreparedCandidateResolver {
        PreparedCandidateResolver(Arc::new(Mutex::new(CacheInner {
            pending: VecDeque::new(),
            server: Partition::new(limits),
            proposals: Partition::new(limits),
        })))
    }

    fn assert_accounting(partition: &Partition) {
        assert_eq!(
            partition.bytes,
            partition
                .entries
                .iter()
                .map(|entry| entry.size)
                .sum::<usize>()
                + partition
                    .work_ids
                    .values()
                    .map(|alias| alias.size)
                    .sum::<usize>()
        );
        assert!(partition.bytes <= partition.limits.max_bytes);
        assert!(partition.entries.len() <= partition.limits.max_entries);
        assert!(partition.work_ids.len() <= partition.limits.max_work_ids);
        assert_eq!(partition.work_id_order.len(), partition.work_ids.len());
        for work_id in &partition.work_id_order {
            assert!(partition.entry_for_work_id(work_id).is_some());
        }
    }

    /// Serializes `block` the way a miner submits it.
    fn submitted_bytes(block: &Block) -> Vec<u8> {
        block
            .zcash_serialize_to_vec()
            .expect("serialization to memory cannot fail")
    }

    #[test]
    fn pending_work_can_reconstruct_but_cannot_publish_early() {
        let cache = PreparedCandidateResolver::default();
        let block = test_block();
        cache.remember_template("pending", block.clone());
        let header = *block.header;
        assert_eq!(cache.resolve("pending", header), Err(StaleWork));
        assert_eq!(
            cache.resolve_pending("pending", *distinct_block(1).header),
            Err(CandidateMismatch)
        );
        let solved = cache.resolve_pending("pending", header).unwrap();
        assert_eq!(solved.block, block);
        assert!(!solved.keeps_prepared_time);
        assert!(solved.server_transaction_bytes.is_none());
        insert(&cache, &block, "pending", ServerTemplate);
        assert_eq!(cache.resolve_pending("pending", header), Err(StaleWork));
        assert!(
            cache
                .resolve("pending", header)
                .unwrap()
                .keeps_prepared_time
        );
    }

    #[test]
    fn pending_work_expires_and_evicts_the_oldest() {
        let cache = PreparedCandidateResolver::default();
        let block = test_block();
        for id in 0..=SERVER_MAX_ENTRIES {
            cache.remember_template(&id.to_string(), block.clone());
        }
        assert_eq!(cache.resolve_pending("0", *block.header), Err(StaleWork));
        assert!(cache.resolve_pending("1", *block.header).is_ok());
        cache.lock().pending[0].expires_at = Instant::now();
        assert_eq!(cache.resolve_pending("1", *block.header), Err(StaleWork));
    }

    #[test]
    fn exact_submissions_reuse_retained_transactions() {
        let cache = PreparedCandidateResolver::default();
        let candidate = test_block();
        insert(&cache, &candidate, "candidate", ServerTemplate);

        let mut solved = Block::clone(&candidate);
        let header = Arc::make_mut(&mut solved.header);
        header.nonce.0[0] ^= 1;
        header.time += chrono::Duration::seconds(1);
        let bytes = submitted_bytes(&solved);

        let decoded = cache
            .decode_submitted(&bytes)
            .expect("a retained candidate's solved block decodes from the cache");
        assert_eq!(
            *decoded,
            Block::zcash_deserialize(&bytes[..]).expect("the submitted bytes parse"),
            "decoding from the cache gives the same block as parsing"
        );
        assert!(Arc::ptr_eq(
            &decoded.transactions[0],
            &candidate.transactions[0]
        ));
    }

    #[test]
    fn proposals_without_a_work_id_are_retained_for_full_submissions() {
        let cache = PreparedCandidateResolver::default();
        let proposal = test_block();
        cache.retain(proposal.clone(), ClientProposal);
        cache.retain(proposal.clone(), ClientProposal);
        assert_eq!(
            cache.lock().proposals.entries.len(),
            1,
            "a repeated proposal is kept once"
        );
        assert_accounting(&cache.lock().proposals);

        let decoded = cache
            .decode_submitted(&submitted_bytes(&proposal))
            .expect("a retained proposal decodes from the cache");
        assert!(Arc::ptr_eq(
            &decoded.transactions[0],
            &proposal.transactions[0]
        ));
    }

    #[test]
    fn proposals_without_work_ids_preserve_active_work_under_cache_pressure() {
        let first = distinct_block(1);
        let second = distinct_block(2);
        for limits in [
            PartitionLimits {
                max_entries: 2,
                max_work_ids: 4,
                max_bytes: usize::MAX,
            },
            PartitionLimits {
                max_entries: 4,
                max_work_ids: 4,
                max_bytes: 2 * (candidate_size(&first) + work_id_alias_size("a")),
            },
        ] {
            let cache = with_limits(limits);
            insert(&cache, &first, "a", ClientProposal);
            insert(&cache, &second, "b", ClientProposal);
            for index in 3..12 {
                let proposal = distinct_block(index);
                cache.retain(proposal.clone(), ClientProposal);
                assert!(cache
                    .decode_submitted(&submitted_bytes(&proposal))
                    .is_none());
                assert!(cache.resolve("a", *first.header).is_ok());
                assert!(cache.resolve("b", *second.header).is_ok());
                assert_accounting(&cache.lock().proposals);
            }
        }
    }

    #[test]
    fn proposals_without_work_ids_evict_only_unreferenced_candidates() {
        let active = distinct_block(1);
        let old = distinct_block(2);
        let replacement = distinct_block(3);
        for limits in [
            PartitionLimits {
                max_entries: 2,
                max_work_ids: 4,
                max_bytes: usize::MAX,
            },
            PartitionLimits {
                max_entries: 4,
                max_work_ids: 4,
                max_bytes: 2 * (candidate_size(&active) + work_id_alias_size("a")),
            },
        ] {
            let cache = with_limits(limits);
            insert(&cache, &active, "a", ClientProposal);
            cache.retain(old.clone(), ClientProposal);
            cache.retain(replacement.clone(), ClientProposal);
            assert!(cache.resolve("a", *active.header).is_ok());
            assert!(cache.decode_submitted(&submitted_bytes(&old)).is_none());
            assert!(cache
                .decode_submitted(&submitted_bytes(&replacement))
                .is_some());

            // Giving a retained proposal a work ID protects it from later alias-free proposals.
            insert(&cache, &replacement, "b", ClientProposal);
            cache.retain(distinct_block(4), ClientProposal);
            assert!(cache.resolve("a", *active.header).is_ok());
            assert!(cache.resolve("b", *replacement.header).is_ok());

            // An expired alias no longer protects its candidate from eviction.
            cache
                .lock()
                .proposals
                .work_ids
                .get_mut("a")
                .unwrap()
                .expires_at = Instant::now();
            let next = distinct_block(5);
            cache.retain(next.clone(), ClientProposal);
            assert!(cache.decode_submitted(&submitted_bytes(&active)).is_none());
            assert!(cache.decode_submitted(&submitted_bytes(&next)).is_some());
            assert!(cache.resolve("b", *replacement.header).is_ok());
            assert_accounting(&cache.lock().proposals);
        }
    }

    #[test]
    fn full_submissions_enforce_the_block_size_limit_when_the_solution_grows() {
        use zakura_chain::transparent::Script;

        let limit = usize::try_from(MAX_BLOCK_BYTES).expect("the block limit fits in memory");
        for submitted_size in [limit - 1, limit, limit + 1] {
            let cache = with_limits(PartitionLimits {
                max_entries: 1,
                max_work_ids: 1,
                max_bytes: SERVER_MAX_BYTES,
            });
            let mut solved = Block::clone(&test_block());
            // Split padding across transactions when the private block limit exceeds 2 MB.
            if MAX_BLOCK_BYTES > zakura_chain::transaction::MAX_TRANSACTION_BYTES {
                let mut padding = solved.transactions[0].clone();
                Arc::make_mut(&mut padding).outputs_mut()[0].lock_script =
                    Script::new(&vec![0; 1_000_000]);
                solved
                    .transactions
                    .resize(limit.div_ceil(1_000_000), padding);
            }
            // Keep the script's CompactSize prefix width fixed while sizing the block.
            let script_len = 65_536;
            Arc::make_mut(&mut solved.transactions[0]).outputs_mut()[0].lock_script =
                Script::new(&vec![0; script_len]);
            let overhead = submitted_bytes(&solved).len() - script_len;
            Arc::make_mut(&mut solved.transactions[0]).outputs_mut()[0].lock_script =
                Script::new(&vec![0; submitted_size - overhead]);
            let bytes = submitted_bytes(&solved);
            assert_eq!(bytes.len(), submitted_size);

            let mut proposal = solved.clone();
            Arc::make_mut(&mut proposal.header).solution = Solution::Regtest([0; 36]);
            let proposal_bytes = submitted_bytes(&proposal);
            assert!(proposal_bytes.len() < limit);
            let proposal = Arc::new(
                Block::zcash_deserialize(&proposal_bytes[..])
                    .expect("the shorter proposal fits the full parser's limit"),
            );
            cache.retain(proposal, ClientProposal);

            let decoded = cache.decode_submitted(&bytes);
            let parsed = Block::zcash_deserialize_bounded(&mut &bytes[..]);
            assert_eq!(decoded.is_some(), submitted_size <= limit);
            assert_eq!(parsed.is_ok(), submitted_size <= limit);
            if let Some(decoded) = decoded {
                assert_eq!(
                    *decoded,
                    parsed.expect("submissions within the limit parse")
                );
            }
        }
    }

    #[test]
    fn inexact_submissions_are_parsed_in_full() {
        let cache = PreparedCandidateResolver::default();
        let candidate = test_block();
        insert(&cache, &candidate, "candidate", ServerTemplate);
        let bytes = submitted_bytes(&candidate);
        let header_len = submitted_bytes(&Block {
            header: candidate.header.clone(),
            transactions: Vec::new(),
        })
        .len()
            - 1;

        let mut changed_transaction = bytes.clone();
        *changed_transaction
            .last_mut()
            .expect("blocks are not empty") ^= 1;
        assert!(cache.decode_submitted(&changed_transaction).is_none());

        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(cache.decode_submitted(&trailing).is_none());

        assert!(cache.decode_submitted(&bytes[..bytes.len() - 1]).is_none());
        assert!(cache.decode_submitted(&bytes[..header_len - 1]).is_none());

        let changed_parent = distinct_block(7);
        assert!(cache
            .decode_submitted(&submitted_bytes(&changed_parent))
            .is_none());
    }

    #[test]
    fn solved_header_fields_reconstruct_original_transactions() {
        let block = test_block();
        let cache = PreparedCandidateResolver::default();
        insert(&cache, &block, "work", ServerTemplate);
        let mut header = *block.header;
        header.time += chrono::Duration::seconds(1);
        header.nonce = [9; 32].into();
        header.solution = Solution::for_proposal_for_network(&Network::Mainnet);
        let solved = cache
            .resolve("work", header)
            .expect("mutable fields can change");
        assert_eq!(*solved.block.header, header);
        assert!(!solved.keeps_prepared_time, "the solve moved the time");
        assert_eq!(solved.block.transactions, block.transactions);
        assert!(Arc::ptr_eq(
            &solved.block.transactions[0],
            &block.transactions[0]
        ));
        let bytes = solved.server_transaction_bytes.unwrap();
        assert!(Arc::ptr_eq(
            &bytes,
            &cache.lock().server.entries[0].transaction_bytes
        ));
        assert_eq!(bytes, serialized_transactions(&block));
        // Mined-block submission sizes a resolved block from the solved header and these bytes.
        assert_eq!(
            solved.block.header.zcash_serialized_size() + bytes.len(),
            solved.block.zcash_serialized_size()
        );
        insert(&cache, &block, "client", ClientProposal);
        assert!(cache
            .resolve("client", header)
            .unwrap()
            .server_transaction_bytes
            .is_none());
        assert_eq!(cache.resolve("missing", header), Err(StaleWork));
    }

    /// Only a solve that keeps the prepared time keeps the contextual checks preparation ran.
    #[test]
    fn a_solve_keeps_the_prepared_time_only_with_the_same_time() {
        let block = test_block();
        let cache = PreparedCandidateResolver::default();
        insert(&cache, &block, "work", ServerTemplate);
        let mut header = *block.header;
        header.nonce = [9; 32].into();
        assert!(cache.resolve("work", header).unwrap().keeps_prepared_time);
        for seconds in [-1, 1] {
            let mut moved = header;
            moved.time += chrono::Duration::seconds(seconds);
            assert!(!cache.resolve("work", moved).unwrap().keeps_prepared_time);
        }

        // A later template that differs only in time shares the entry and keeps its own time.
        let mut later = (*block).clone();
        Arc::make_mut(&mut later.header).time += chrono::Duration::seconds(5);
        insert(&cache, &Arc::new(later.clone()), "later", ServerTemplate);
        assert_eq!(
            cache.lock().server.entries.len(),
            1,
            "equivalent candidates share"
        );
        assert!(
            cache
                .resolve("later", *later.header)
                .unwrap()
                .keeps_prepared_time
        );
        assert!(
            !cache
                .resolve("later", *block.header)
                .unwrap()
                .keeps_prepared_time
        );
        assert!(
            cache
                .resolve("work", *block.header)
                .unwrap()
                .keeps_prepared_time
        );
    }

    #[test]
    fn every_preserved_header_field_rejects_mismatch() {
        let block = test_block();
        let cache = PreparedCandidateResolver::default();
        insert(&cache, &block, "work", ServerTemplate);
        let mut changed = vec![*block.header; 5];
        changed[0].version ^= 1;
        changed[1].previous_block_hash = Hash([1; 32]);
        changed[2].merkle_root = Default::default();
        changed[3].commitment_bytes[0] ^= 1;
        changed[4].difficulty_threshold = INVALID_COMPACT_DIFFICULTY;
        for header in changed {
            assert_eq!(cache.resolve("work", header), Err(CandidateMismatch));
        }
        assert!(cache.resolve("work", *block.header).is_ok());
    }

    #[test]
    fn equivalent_candidates_share_one_canonical_block() {
        let original = test_block();
        let mut changed = original.clone();
        let header = Arc::make_mut(&mut Arc::make_mut(&mut changed).header);
        header.time += chrono::Duration::seconds(1);
        header.nonce = [7; 32].into();
        header.solution = Solution::for_proposal_for_network(&Network::Mainnet);
        let cache = PreparedCandidateResolver::default();
        insert(&cache, &original, "first", ServerTemplate);
        insert(&cache, &changed, "second", ServerTemplate);
        assert!(cache.resolve("first", *original.header).is_ok());
        assert!(cache.resolve("second", *changed.header).is_ok());
        let inner = cache.lock();
        assert_eq!(inner.server.entries.len(), 1);
        assert_eq!(inner.server.work_ids.len(), 2);
        assert!(Arc::ptr_eq(&inner.server.entries[0].block, &original));
        assert_accounting(&inner.server);
    }

    #[test]
    fn identical_headers_with_different_transactions_are_distinct_candidates() {
        let original = test_block();
        let mut changed = original.clone();
        Arc::make_mut(&mut changed)
            .transactions
            .push(original.transactions[0].clone());
        let cache = PreparedCandidateResolver::default();
        insert(&cache, &original, "first", ServerTemplate);
        insert(&cache, &changed, "second", ServerTemplate);
        assert_eq!(cache.lock().server.entries.len(), 2);
        assert_eq!(
            cache
                .resolve("first", *original.header)
                .unwrap()
                .block
                .transactions,
            original.transactions
        );
        assert_eq!(
            cache
                .resolve("second", *changed.header)
                .unwrap()
                .block
                .transactions,
            changed.transactions
        );
    }

    #[test]
    fn a_reused_work_id_cannot_replace_its_same_source_candidate() {
        for source in [ServerTemplate, ClientProposal] {
            let cache = PreparedCandidateResolver::default();
            let original = distinct_block(1);
            let replacement = distinct_block(2);
            insert(&cache, &original, "shared", source);
            insert(&cache, &replacement, "shared", source);
            assert!(cache.resolve("shared", *original.header).is_ok());
            assert_eq!(
                cache.resolve("shared", *replacement.header),
                Err(CandidateMismatch)
            );
            let mut inner = cache.lock();
            assert_eq!(inner.partition(source).entries.len(), 1);
            assert_accounting(inner.partition(source));
        }
    }

    #[test]
    fn server_alias_wins_collisions_in_either_insertion_order() {
        for server_first in [true, false] {
            for same_candidate in [true, false] {
                let cache = PreparedCandidateResolver::default();
                let server = distinct_block(1);
                let proposal = distinct_block(if same_candidate { 1 } else { 2 });
                let mut candidates = [(ServerTemplate, &server), (ClientProposal, &proposal)];
                if !server_first {
                    candidates.reverse();
                }
                for (source, block) in candidates {
                    insert(&cache, block, "shared", source);
                }
                assert!(cache.resolve("shared", *server.header).is_ok());
                if !same_candidate {
                    assert_eq!(
                        cache.resolve("shared", *proposal.header),
                        Err(CandidateMismatch)
                    );
                }
                let inner = cache.lock();
                assert!(inner.server.work_ids.contains_key("shared"));
                assert!(!inner.proposals.work_ids.contains_key("shared"));
                assert_accounting(&inner.server);
                assert_accounting(&inner.proposals);
            }
        }
    }

    #[test]
    fn same_content_has_independently_retained_source_aliases() {
        let cache = PreparedCandidateResolver::default();
        let block = test_block();
        insert(&cache, &block, "server", ServerTemplate);
        insert(&cache, &block, "proposal", ClientProposal);
        assert!(cache.resolve("server", *block.header).is_ok());
        assert!(cache.resolve("proposal", *block.header).is_ok());
        let inner = cache.lock();
        assert_eq!(inner.server.entries.len(), 1);
        assert_eq!(inner.proposals.entries.len(), 1);
        assert_accounting(&inner.server);
        assert_accounting(&inner.proposals);
    }

    #[test]
    fn alias_caps_evict_only_the_same_sources_oldest_alias() {
        let block = test_block();
        for (source, other, cap) in [
            (ServerTemplate, ClientProposal, SERVER_MAX_WORK_IDS),
            (ClientProposal, ServerTemplate, PROPOSAL_MAX_WORK_IDS),
        ] {
            let cache = PreparedCandidateResolver::default();
            insert(&cache, &block, "other", other);
            for index in 0..=cap {
                insert(&cache, &block, &format!("work-{index}"), source);
            }
            assert_eq!(cache.resolve("work-0", *block.header), Err(StaleWork));
            assert!(cache.resolve("work-1", *block.header).is_ok());
            assert!(cache.resolve(&format!("work-{cap}"), *block.header).is_ok());
            assert!(cache.resolve("other", *block.header).is_ok());
            let mut inner = cache.lock();
            let partition = inner.partition(source);
            assert_eq!(partition.entries.len(), 1);
            assert_eq!(partition.work_ids.len(), cap);
            assert_accounting(&inner.server);
            assert_accounting(&inner.proposals);
        }
    }

    #[test]
    fn candidate_caps_evict_only_the_same_sources_oldest_candidate_and_aliases() {
        for (source, other, cap) in [
            (ServerTemplate, ClientProposal, SERVER_MAX_ENTRIES),
            (ClientProposal, ServerTemplate, PROPOSAL_MAX_ENTRIES),
        ] {
            let cache = PreparedCandidateResolver::default();
            let other_block = distinct_block(100);
            insert(&cache, &other_block, "other", other);
            for index in 0..=cap {
                insert(
                    &cache,
                    &distinct_block(index),
                    &format!("work-{index}"),
                    source,
                );
                if index == 0 {
                    insert(&cache, &distinct_block(index), "old-alias", source);
                }
            }
            assert_eq!(
                cache.resolve("work-0", *distinct_block(0).header),
                Err(StaleWork)
            );
            assert_eq!(
                cache.resolve("old-alias", *distinct_block(0).header),
                Err(StaleWork)
            );
            assert!(cache.resolve("work-1", *distinct_block(1).header).is_ok());
            assert!(cache.resolve("other", *other_block.header).is_ok());
            let mut inner = cache.lock();
            assert_eq!(inner.partition(source).entries.len(), cap);
            assert_accounting(&inner.server);
            assert_accounting(&inner.proposals);
        }
    }

    #[test]
    fn resolved_body_outlives_rpc_candidate_eviction() {
        let cache = with_limits(PartitionLimits {
            max_entries: 1,
            max_work_ids: 2,
            max_bytes: usize::MAX,
        });
        let original = distinct_block(1);
        insert(&cache, &original, "original", ServerTemplate);
        let resolved = cache
            .resolve("original", *original.header)
            .expect("the original candidate resolves before eviction");
        insert(&cache, &distinct_block(2), "replacement", ServerTemplate);
        assert_eq!(cache.resolve("original", *original.header), Err(StaleWork));
        drop(cache);
        assert_eq!(resolved.block, original);
        assert!(Arc::ptr_eq(
            &resolved.block.transactions[0],
            &original.transactions[0]
        ));
    }

    #[test]
    fn fresh_alias_refreshes_only_its_canonical_candidate() {
        let cache = with_limits(PartitionLimits {
            max_entries: 2,
            max_work_ids: 4,
            max_bytes: SERVER_MAX_BYTES,
        });
        let first = distinct_block(1);
        let second = distinct_block(2);
        let third = distinct_block(3);
        insert(&cache, &first, "first", ServerTemplate);
        insert(&cache, &second, "second", ServerTemplate);
        let old_expiry = Instant::now() + ENTRY_TTL / 2;
        {
            let mut inner = cache.lock();
            inner.server.entries[0].expires_at = old_expiry;
            inner.server.work_ids.get_mut("first").unwrap().expires_at = old_expiry;
        }
        insert(&cache, &first, "fresh", ServerTemplate);
        insert(&cache, &third, "third", ServerTemplate);
        assert!(cache.resolve("first", *first.header).is_ok());
        assert!(cache.resolve("fresh", *first.header).is_ok());
        assert_eq!(cache.resolve("second", *second.header), Err(StaleWork));
        let inner = cache.lock();
        assert!(inner.server.entry_for_work_id("first").unwrap().expires_at > old_expiry);
        assert_eq!(inner.server.work_ids["first"].expires_at, old_expiry);
        assert_accounting(&inner.server);
    }

    #[test]
    fn candidate_expiry_removes_all_its_aliases_and_bytes() {
        for source in [ServerTemplate, ClientProposal] {
            let cache = PreparedCandidateResolver::default();
            let block = test_block();
            insert(&cache, &block, "first", source);
            insert(&cache, &block, "second", source);
            cache.lock().partition(source).entries[0].expires_at = Instant::now();
            assert_eq!(cache.resolve("first", *block.header), Err(StaleWork));
            assert_eq!(cache.resolve("second", *block.header), Err(StaleWork));
            let mut inner = cache.lock();
            let partition = inner.partition(source);
            assert!(partition.entries.is_empty());
            assert!(partition.work_ids.is_empty());
            assert_eq!(partition.bytes, 0);
            assert_accounting(partition);
        }
    }

    #[test]
    fn alias_expiry_does_not_expire_other_aliases_or_renew_on_lookup() {
        let cache = PreparedCandidateResolver::default();
        let block = test_block();
        insert(&cache, &block, "old", ServerTemplate);
        insert(&cache, &block, "fresh", ServerTemplate);
        let (candidate_expiry, fresh_expiry) = {
            let mut inner = cache.lock();
            inner.server.work_ids.get_mut("old").unwrap().expires_at = Instant::now();
            (
                inner.server.entries[0].expires_at,
                inner.server.work_ids["fresh"].expires_at,
            )
        };
        assert_eq!(cache.resolve("old", *block.header), Err(StaleWork));
        assert!(cache.resolve("fresh", *block.header).is_ok());
        let inner = cache.lock();
        assert_eq!(inner.server.entries[0].expires_at, candidate_expiry);
        assert_eq!(inner.server.work_ids["fresh"].expires_at, fresh_expiry);
        assert_eq!(inner.server.work_ids.len(), 1);
        assert_accounting(&inner.server);
    }

    #[test]
    fn expiry_is_ten_minutes_and_expired_aliases_can_be_reused() {
        assert_eq!(ENTRY_TTL, Duration::from_secs(600));
        let cache = PreparedCandidateResolver::default();
        let first = distinct_block(1);
        let second = distinct_block(2);
        let before = Instant::now();
        insert(&cache, &first, "work", ServerTemplate);
        let after = Instant::now();
        {
            let mut inner = cache.lock();
            let expiry = inner.server.work_ids["work"].expires_at;
            assert!(expiry >= before + ENTRY_TTL && expiry <= after + ENTRY_TTL);
            inner.server.work_ids.get_mut("work").unwrap().expires_at = before;
        }
        insert(&cache, &second, "work", ServerTemplate);
        assert!(cache.resolve("work", *second.header).is_ok());
        assert_eq!(cache.resolve("work", *first.header), Err(CandidateMismatch));
        assert_accounting(&cache.lock().server);
    }

    #[test]
    fn byte_limits_reject_oversized_blocks_and_aliases_without_eviction() {
        let block = test_block();
        let budget = candidate_size(&block) + work_id_alias_size("work");
        let cache = with_limits(PartitionLimits {
            max_entries: 4,
            max_work_ids: 4,
            max_bytes: budget,
        });
        for source in [ServerTemplate, ClientProposal] {
            let work_id = if source == ServerTemplate {
                "work"
            } else {
                "prop"
            };
            insert(&cache, &block, work_id, source);
            insert(&cache, &block, &"x".repeat(budget), source);
            let mut oversized = distinct_block(1);
            Arc::make_mut(&mut oversized).transactions.reserve(budget);
            insert(&cache, &oversized, "huge", source);
            assert!(cache.resolve(work_id, *block.header).is_ok());
            assert_eq!(cache.resolve("huge", *oversized.header), Err(StaleWork));
        }
        let inner = cache.lock();
        assert_eq!(inner.server.bytes, budget);
        assert_eq!(inner.proposals.bytes, budget);
        assert_accounting(&inner.server);
        assert_accounting(&inner.proposals);
    }

    #[test]
    fn candidate_byte_pressure_evicts_the_oldest_candidate() {
        let first = distinct_block(1);
        let budget = 2 * (candidate_size(&first) + work_id_alias_size("work-1"));
        let cache = with_limits(PartitionLimits {
            max_entries: 8,
            max_work_ids: 8,
            max_bytes: budget,
        });
        for index in 1..=3 {
            insert(
                &cache,
                &distinct_block(index),
                &format!("work-{index}"),
                ServerTemplate,
            );
        }
        assert_eq!(cache.resolve("work-1", *first.header), Err(StaleWork));
        assert!(cache.resolve("work-2", *distinct_block(2).header).is_ok());
        assert!(cache.resolve("work-3", *distinct_block(3).header).is_ok());
        let inner = cache.lock();
        assert_eq!(inner.server.entries.len(), 2);
        assert_accounting(&inner.server);
    }

    #[test]
    fn alias_byte_pressure_evicts_old_aliases_without_duplicating_the_block() {
        let block = test_block();
        let budget = candidate_size(&block) + 2 * work_id_alias_size("work-1");
        let cache = with_limits(PartitionLimits {
            max_entries: 8,
            max_work_ids: 8,
            max_bytes: budget,
        });
        for index in 1..=3 {
            insert(&cache, &block, &format!("work-{index}"), ServerTemplate);
        }
        assert_eq!(cache.resolve("work-1", *block.header), Err(StaleWork));
        assert!(cache.resolve("work-2", *block.header).is_ok());
        assert!(cache.resolve("work-3", *block.header).is_ok());
        let inner = cache.lock();
        assert_eq!(inner.server.entries.len(), 1);
        assert_eq!(inner.server.bytes, budget);
        assert_accounting(&inner.server);
    }

    #[test]
    fn byte_accounting_counts_block_capacity_and_both_owned_alias_strings() {
        let block = test_block();
        let mut reserved = block.clone();
        Arc::make_mut(&mut reserved).transactions.reserve(100);
        let extra_capacity = reserved.transactions.capacity() - block.transactions.capacity();
        assert_eq!(
            candidate_size(&reserved) - candidate_size(&block),
            extra_capacity * size_of::<Arc<zakura_chain::transaction::Transaction>>()
        );
        assert_eq!(
            work_id_alias_size("longer") - work_id_alias_size("x"),
            2 * ("longer".len() - "x".len())
        );
    }

    #[test]
    fn server_bytes_scale_with_the_block_size_cap() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(server_max_bytes(2_000_000), 48 * MIB);
        assert_eq!(server_max_bytes(8_000_000), 256 * MIB);
        assert_eq!(server_max_bytes(16_000_000), 512 * MIB);
        assert_eq!(server_max_bytes(32_000_000), 1024 * MIB);
    }

    #[test]
    fn production_limits_bound_both_sources_independently() {
        let cache = PreparedCandidateResolver::default();
        let inner = cache.lock();
        assert_eq!(inner.server.limits.max_entries, 24);
        assert_eq!(inner.server.limits.max_work_ids, 3_072);
        assert_eq!(
            inner.server.limits.max_bytes + inner.server.limits.max_bytes / 3,
            server_max_bytes(MAX_BLOCK_BYTES)
        );
        assert_eq!(inner.proposals.limits.max_entries, 8);
        assert_eq!(inner.proposals.limits.max_work_ids, 1_024);
        assert_eq!(inner.proposals.limits.max_bytes, 16 * 1024 * 1024);
    }

    #[test]
    fn oversized_alias_for_a_retained_candidate_does_not_remove_a_proposal_alias() {
        let compact = test_block();
        let mut reserved = compact.clone();
        Arc::make_mut(&mut reserved).transactions.reserve(100);
        let budget = candidate_size(&reserved) + work_id_alias_size("a");
        let cache = with_limits(PartitionLimits {
            max_entries: 4,
            max_work_ids: 4,
            max_bytes: budget,
        });
        insert(&cache, &reserved, "a", ServerTemplate);
        let proposal = distinct_block(1);
        let shared = "shared";
        insert(&cache, &proposal, shared, ClientProposal);
        insert(&cache, &compact, shared, ServerTemplate);
        assert!(cache.resolve("a", *compact.header).is_ok());
        assert!(cache.resolve(shared, *proposal.header).is_ok());
        let inner = cache.lock();
        assert!(!inner.server.work_ids.contains_key(shared));
        assert_accounting(&inner.server);
        assert_accounting(&inner.proposals);
    }

    #[test]
    fn fresh_alias_can_evict_unreferenced_candidates_under_byte_pressure() {
        let first = distinct_block(1);
        let second = distinct_block(2);
        let budget = 2 * (candidate_size(&first) + work_id_alias_size("a"));
        let cache = with_limits(PartitionLimits {
            max_entries: 4,
            max_work_ids: 4,
            max_bytes: budget,
        });
        insert(&cache, &first, "a", ServerTemplate);
        insert(&cache, &second, "b", ServerTemplate);
        {
            let mut inner = cache.lock();
            inner.server.remove_work_id("a");
            inner.server.remove_work_id("b");
        }
        let large_alias = "x".repeat(work_id_alias_size("a") + 1);
        insert(&cache, &second, &large_alias, ServerTemplate);
        assert!(cache.resolve(&large_alias, *second.header).is_ok());
        let inner = cache.lock();
        assert_eq!(inner.server.entries.len(), 1);
        assert_accounting(&inner.server);
    }

    #[test]
    fn clones_share_aliases_and_debug_reports_only_cache_counts() {
        let cache = PreparedCandidateResolver::default();
        let cloned = cache.clone();
        let block = test_block();
        insert(&cache, &block, "secret-work-id", ServerTemplate);
        assert!(cloned.resolve("secret-work-id", *block.header).is_ok());
        let debug = format!("{cache:?}");
        assert!(debug.contains("server_entries: 1"));
        assert!(!debug.contains("secret-work-id"));
    }
}

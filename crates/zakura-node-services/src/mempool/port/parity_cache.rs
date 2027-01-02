//! Immutable padded transaction symbols for BPv1 parity recovery.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use zakura_chain::serialization::ZcashSerialize;

/// Number of bytes in one symbol, including its zero suffix.
pub const PARITY_SYMBOL_BYTES: usize = 8192;
/// Digest domain shared with the parity codec.
pub const PARITY_DOMAIN: &[u8] = b"zakura-parity-replay/v4";

// Limit live padded symbols across snapshots, pool resets and recovery readers.
// Allow 256 bytes per symbol for the digest, key, handles and allocation headers.
const MAX_ENTRIES: usize = 4 * (block::MAX_BLOCK_BYTES as usize).div_ceil(PARITY_SYMBOL_BYTES);
/// Fixed memory allowance for four blocks of padded mempool symbols.
pub const PARITY_CACHE_BYTES: u64 = (MAX_ENTRIES * (PARITY_SYMBOL_BYTES + 256)) as u64;
static LIVE: AtomicUsize = AtomicUsize::new(0);

struct Slot(&'static AtomicUsize);

impl Slot {
    fn acquire(counter: &'static AtomicUsize) -> Option<Self> {
        counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < MAX_ENTRIES).then_some(n + 1)
            })
            .ok()
            .map(|_| Self(counter))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[test]
fn last_owner_releases_the_symbol_slot() {
    static USED: AtomicUsize = AtomicUsize::new(MAX_ENTRIES - 1);
    let slot = Arc::new(Slot::acquire(&USED).unwrap());
    let reader = slot.clone();
    drop(slot);
    assert!(Slot::acquire(&USED).is_none());
    drop(reader);
    assert!(Slot::acquire(&USED).is_some());
}

/// A complete one-transaction symbol. The digest always covers the padding.
pub struct ParitySymbol {
    digest: [u8; 32],
    bytes: Vec<u8>,
    _slot: Slot,
}

impl fmt::Debug for ParitySymbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParitySymbol").finish_non_exhaustive()
    }
}

impl ParitySymbol {
    fn new(tx: &UnminedTx) -> Option<Self> {
        if tx.size() > PARITY_SYMBOL_BYTES {
            return None;
        }
        let slot = Slot::acquire(&LIVE)?;
        let mut bytes = Vec::with_capacity(PARITY_SYMBOL_BYTES);
        tx.transaction().zcash_serialize(&mut bytes).ok()?;
        if bytes.len() != tx.size() {
            return None;
        }
        bytes.resize(PARITY_SYMBOL_BYTES, 0);
        let mut hash = blake3::Hasher::new();
        hash.update(PARITY_DOMAIN).update(&[4]).update(&bytes);
        Some(Self {
            digest: *hash.finalize().as_bytes(),
            bytes,
            _slot: slot,
        })
    }

    /// Padded symbol digest.
    pub fn digest(&self) -> &[u8; 32] {
        &self.digest
    }

    /// Canonical bytes plus padding.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct ParityCache {
    entries: SharedMap<UnminedTxId, Arc<ParitySymbol>>,
}

impl ParityCache {
    pub(super) fn insert(&mut self, tx: &UnminedTx) {
        if let Some(entry) = ParitySymbol::new(tx) {
            self.entries.insert(tx.id(), Arc::new(entry));
        }
    }

    pub(super) fn remove(&mut self, id: &UnminedTxId) {
        self.entries.remove(id);
    }
}

impl PoolSnapshot {
    /// Whether the snapshot contains any precomputed symbols.
    pub fn has_parity_cache(&self) -> bool {
        !self.parity.entries.is_empty()
    }

    /// Look up by full identity after resolving the compact hint.
    pub fn parity_symbol(&self, id: UnminedTxId) -> Option<Arc<ParitySymbol>> {
        self.parity.entries.get(&id).cloned()
    }
}

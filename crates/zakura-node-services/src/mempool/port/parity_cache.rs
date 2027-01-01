//! Immutable padded transaction symbols for the private parity experiment.
use super::*;
use zakura_chain::serialization::ZcashSerialize;

/// Number of bytes in one symbol, including its zero suffix.
pub const PARITY_SYMBOL_BYTES: usize = 8192;
/// Digest domain shared with the private parity codec.
pub const PARITY_DOMAIN: &[u8] = b"zakura-parity-replay/v4";

/// A complete one-transaction symbol. The digest always covers the padding.
pub struct ParitySymbol {
    digest: [u8; 32],
    bytes: Option<Vec<u8>>,
}

impl fmt::Debug for ParitySymbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParitySymbol").finish_non_exhaustive()
    }
}

impl ParitySymbol {
    fn new(tx: &UnminedTx, retain: bool) -> Option<Self> {
        if tx.size() > PARITY_SYMBOL_BYTES {
            return None;
        }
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
            bytes: retain.then_some(bytes),
        })
    }

    /// Padded symbol digest.
    pub fn digest(&self) -> &[u8; 32] {
        &self.digest
    }

    /// Canonical bytes plus padding, when the snapshot retains them.
    pub fn bytes(&self) -> Option<&[u8]> {
        self.bytes.as_deref()
    }
}

#[derive(Clone, Debug)]
pub(super) struct ParityCache {
    retain: bool,
    entries: SharedMap<UnminedTxId, Arc<ParitySymbol>>,
}

impl ParityCache {
    pub(super) fn configured() -> Option<Self> {
        let on = |name| std::env::var_os(name).as_deref() == Some(std::ffi::OsStr::new("1"));
        if cfg!(zakura_sim) || block::MAX_BLOCK_BYTES != 256_000_000 || !on("WAVE_PARITY") {
            return None;
        }
        let retain = on("WAVE_PARITY_CACHE");
        (retain || on("WAVE_PARITY_DIGEST")).then(|| Self {
            retain,
            entries: SharedMap::default(),
        })
    }

    pub(super) fn insert(&mut self, tx: &UnminedTx) {
        if let Some(entry) = ParitySymbol::new(tx, self.retain) {
            self.entries.insert(tx.id(), Arc::new(entry));
        }
    }

    pub(super) fn remove(&mut self, id: &UnminedTxId) {
        self.entries.remove(id);
    }
}

impl PoolSnapshot {
    /// Whether this snapshot holds a private parity index.
    pub fn has_parity_cache(&self) -> bool {
        self.parity.is_some()
    }

    /// Look up by full identity after resolving the compact hint.
    pub fn parity_symbol(&self, id: UnminedTxId) -> Option<Arc<ParitySymbol>> {
        self.parity.as_ref()?.entries.get(&id).cloned()
    }
}

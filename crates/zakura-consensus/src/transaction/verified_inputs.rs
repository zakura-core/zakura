//! Transactions whose input checks passed in mempool verification.
//!
//! Block verification repeated every script and post-quantum (PQ) signature check that the
//! mempool had already run on the same transaction. A transaction's input checks are a function
//! of the transaction, the outputs it spends and the network upgrade alone:
//!
//! - The key holds the transaction's [`UnminedTxId`]. A v1 to v4 ID hashes the whole
//!   transaction. A later ID pairs the ZIP 244 transaction ID with the authorizing-data digest,
//!   which together commit to every field, the unlock scripts included.
//! - An outpoint names one output: the ID of the transaction that created it commits to that
//!   output. The mempool and a block therefore check an input against the same value and script.
//! - The signature digest and the PQ rules depend on the network upgrade, which the key holds.
//!   The script flags depend on the transaction version.
//!
//! So a block transaction with a recorded key has inputs that pass, and its checks are skipped.
//! Every other rule still runs on it: the inputs must be unspent at the block's parent, and the
//! values, fees, sigops, lock time, expiry and shielded proofs are all checked as before.

use std::collections::HashSet;

use zakura_chain::{parameters::NetworkUpgrade, transaction::UnminedTxId};

/// The most keys one generation holds.
///
/// The default mempool cost limit admits at most 8,000 transactions (ZIP 401). A generation
/// holds twice that, so a transaction stays recorded while it is in the mempool even when the
/// mempool rejects as many verified transactions as it holds. Two generations use about 3 MB.
/// Private runs allow 32,000 transactions per 32 MB of block capacity.
/// Keep at least four pool turnovers at 32 MB and two at 128 MB.
const GENERATION_KEYS: usize = match zakura_chain::block::MAX_BLOCK_BYTES {
    128_000_000.. => 262_144,
    32_000_000.. => 131_072,
    _ => 16_384,
};

fn generation_keys() -> usize {
    static CAPACITY: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        if !cfg!(zakura_sim)
            && zakura_chain::block::MAX_BLOCK_BYTES == 256_000_000
            && std::env::var_os("WAVE_BIG_INPUT_CACHE").as_deref()
                == Some(std::ffi::OsStr::new("1"))
        {
            524_288
        } else {
            GENERATION_KEYS
        }
    });
    *CAPACITY
}

/// The transactions whose transparent and PQ input checks all passed, and the network upgrade
/// they passed under.
///
/// Holds at most twice [`generation_keys()`] keys. A full generation replaces the older one, so a
/// key is kept for at least [`generation_keys()`] later insertions. Forgetting a key only makes a
/// block repeat the checks.
#[derive(Debug, Default)]
pub(super) struct VerifiedInputs {
    current: HashSet<(UnminedTxId, NetworkUpgrade)>,
    previous: HashSet<(UnminedTxId, NetworkUpgrade)>,
}

impl VerifiedInputs {
    /// Records that every input check of the transaction `id` passed under `upgrade`.
    ///
    /// `id` must be computed from the transaction whose checks passed.
    pub(super) fn insert(&mut self, id: UnminedTxId, upgrade: NetworkUpgrade) {
        if self.current.len() >= generation_keys() {
            // Emit one record so concurrent tracing cannot split its fields.
            let record = format!(
                "PQ_ROTATE evicted={} retained={}\n",
                self.previous.len(),
                self.current.len()
            );
            std::io::Write::write_all(&mut std::io::stderr(), record.as_bytes())
                .expect("write experiment record");
            self.previous = std::mem::take(&mut self.current);
        }
        self.current.insert((id, upgrade));
    }

    /// Returns whether every input check of the transaction `id` passed under `upgrade`.
    pub(super) fn contains(&self, id: UnminedTxId, upgrade: NetworkUpgrade) -> bool {
        let key = (id, upgrade);
        self.current.contains(&key) || self.previous.contains(&key)
    }
}

#[cfg(test)]
mod tests {
    use zakura_chain::transaction::{AuthDigest, Hash, WtxId};

    use super::*;

    fn id(index: usize, auth_digest: u8) -> UnminedTxId {
        let mut hash = [0; 32];
        hash[..8].copy_from_slice(&index.to_le_bytes());
        UnminedTxId::Witnessed(WtxId {
            id: Hash(hash),
            auth_digest: AuthDigest([auth_digest; 32]),
        })
    }

    /// A key matches only the same authorizing data and the same network upgrade.
    #[test]
    fn a_key_binds_the_authorizing_data_and_the_network_upgrade() {
        let mut verified = VerifiedInputs::default();
        verified.insert(id(0, 1), NetworkUpgrade::Nu7);

        assert!(verified.contains(id(0, 1), NetworkUpgrade::Nu7));
        assert!(!verified.contains(id(0, 2), NetworkUpgrade::Nu7));
        assert!(!verified.contains(id(0, 1), NetworkUpgrade::Nu8));
        assert!(!verified.contains(
            UnminedTxId::Legacy(id(0, 1).mined_id()),
            NetworkUpgrade::Nu7
        ));
    }

    /// A key outlives a full generation of later keys, and the set stays within two generations.
    #[test]
    fn keys_last_one_generation_and_the_set_is_bounded() {
        let mut verified = VerifiedInputs::default();
        for index in 0..=generation_keys() {
            verified.insert(id(index, 0), NetworkUpgrade::Nu7);
        }
        assert!(verified.contains(id(0, 0), NetworkUpgrade::Nu7));

        for index in generation_keys() + 1..=3 * generation_keys() {
            verified.insert(id(index, 0), NetworkUpgrade::Nu7);
            assert!(verified.current.len() + verified.previous.len() <= 2 * generation_keys());
        }
        assert!(!verified.contains(id(0, 0), NetworkUpgrade::Nu7));
        assert!(verified.contains(id(3 * generation_keys(), 0), NetworkUpgrade::Nu7));
    }
}

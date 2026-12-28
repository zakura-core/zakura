//! Lazy verification keys shared by concurrent payment checks.

use super::Recovery;
use orchard::circuit::{
    ironwood_joinsplit::SpendingKeyJoinSplitKey, OrchardRecoveryKey, SaplingRecoveryKey,
};
use std::sync::{Mutex, OnceLock};

pub(super) static IRONWOOD_2X2_KEY: VerificationKey<SpendingKeyJoinSplitKey<2>> =
    VerificationKey::new();
pub(super) static IRONWOOD_5X5_KEY: VerificationKey<SpendingKeyJoinSplitKey<5>> =
    VerificationKey::new();
pub(super) static SAPLING_WITHDRAWAL_KEY: VerificationKey<SaplingRecoveryKey> =
    VerificationKey::new();
pub(super) static ORCHARD_WITHDRAWAL_KEY: VerificationKey<OrchardRecoveryKey> =
    VerificationKey::new();

impl Recovery<'_> {
    /// Prepare payment and withdrawal keys before the node starts verification.
    /// This blocks the calling thread. A failed key can be retried on the next call.
    pub fn preload_verification_keys() -> Result<(), String> {
        IRONWOOD_2X2_KEY
            .get(SpendingKeyJoinSplitKey::new)
            .map_err(|e| format!("Ironwood 2x2: {e}"))?;
        IRONWOOD_5X5_KEY
            .get(SpendingKeyJoinSplitKey::new)
            .map_err(|e| format!("Ironwood 5x5: {e}"))?;
        SAPLING_WITHDRAWAL_KEY
            .get(SaplingRecoveryKey::compile)
            .map_err(|e| format!("Sapling withdrawal: {e}"))?;
        ORCHARD_WITHDRAWAL_KEY
            .get(OrchardRecoveryKey::compile)
            .map_err(|e| format!("Orchard withdrawal: {e}"))?;
        Ok(())
    }
}

pub(super) struct VerificationKey<K> {
    value: OnceLock<K>,
    initializing: Mutex<()>,
}

impl<K: Send + 'static> VerificationKey<K> {
    pub(super) const fn new() -> Self {
        Self {
            value: OnceLock::new(),
            initializing: Mutex::new(()),
        }
    }

    /// Local failures leave the key empty so the next caller can retry.
    pub(super) fn get(&self, compile: fn() -> Result<K, String>) -> Result<&K, String> {
        if let Some(key) = self.value.get() {
            return Ok(key);
        }
        let _guard = self.initializing.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(key) = self.value.get() {
            return Ok(key);
        }

        // Calling install directly from a Rayon worker lets it start another
        // verification while waiting and block on its own initialization.
        // A plain thread join cannot run queued jobs. Nested joins during key
        // construction use separate workers with room for debug builds.
        let key = std::thread::Builder::new()
            .spawn(move || {
                let workers = rayon::ThreadPoolBuilder::new()
                    .num_threads(2)
                    .stack_size(16 * 1024 * 1024)
                    .build()
                    .map_err(|e| e.to_string())?;
                workers.install(compile)
            })
            .map_err(|e| e.to_string())?
            .join()
            .map_err(|_| "verification key worker panicked".to_owned())??;
        Ok(self.value.get_or_init(|| key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, time::Duration};

    #[test]
    fn preload_leaves_all_payment_and_withdrawal_keys_ready() {
        Recovery::preload_verification_keys().unwrap();

        assert!(IRONWOOD_2X2_KEY.value.get().is_some());
        assert!(IRONWOOD_5X5_KEY.value.get().is_some());
        assert!(SAPLING_WITHDRAWAL_KEY.value.get().is_some());
        assert!(ORCHARD_WITHDRAWAL_KEY.value.get().is_some());
    }

    #[test]
    fn a_local_error_does_not_poison_the_key() {
        let key = VerificationKey::new();
        assert!(key.get(|| Err("worker unavailable".into())).is_err());
        assert_eq!(key.get(|| Ok(7)), Ok(&7));
        assert_eq!(key.get(|| panic!("key already built")), Ok(&7));
    }

    #[test]
    fn one_rayon_worker_can_verify_two_cold_payments() {
        static KEY: VerificationKey<u8> = VerificationKey::new();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let (send, recv) = mpsc::channel();
        // Queue both jobs before the worker starts either verification.
        pool.install(move || {
            for _ in 0..2 {
                let send = send.clone();
                rayon::spawn_fifo(move || {
                    let value = KEY.get(|| Ok(rayon::join(|| 3, || 4).0)).copied();
                    send.send(value).unwrap();
                });
            }
        });
        for _ in 0..2 {
            assert_eq!(recv.recv_timeout(Duration::from_secs(15)).unwrap(), Ok(3));
        }
    }
}

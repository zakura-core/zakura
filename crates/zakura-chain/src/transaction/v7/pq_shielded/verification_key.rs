//! Lazy verification keys shared by node startup and PQ shielded proof checks.
use super::{CheckedPqShielded, PqShieldedOperation};
use crate::transparent;
use orchard::circuit::{
    ironwood_joinsplit::{BonsaiJoinSplitKey, BonsaiJoinSplitVerifier},
    KeySwitchAuthKey, KeySwitchOrchardKey, KeySwitchValidityKey, SaplingRecoveryKey,
};
use std::sync::{Mutex, OnceLock};
use zcash_primitives::transaction::v7::{
    ironwood_joinsplit::JoinSplitShape,
    pq_shielded::{PreparedPayment, Verifier},
    PqTxOut,
};
use zcash_transparent::bundle::TxOut;

static BONSAI_PAYMENT_2X2_KEY: VerificationKey<BonsaiJoinSplitVerifier<2>> = VerificationKey::new();
static BONSAI_PAYMENT_5X5_KEY: VerificationKey<BonsaiJoinSplitVerifier<5>> = VerificationKey::new();
static SAPLING_WITHDRAWAL_KEY: VerificationKey<SaplingRecoveryKey> = VerificationKey::new();
static KEY_SWITCH_AUTHORIZATION_KEY: VerificationKey<KeySwitchAuthKey> = VerificationKey::new();
static KEY_SWITCH_VALIDITY_KEY: VerificationKey<KeySwitchValidityKey> = VerificationKey::new();
static ORCHARD_KEY_SWITCH_SPEND_KEY: VerificationKey<KeySwitchOrchardKey> = VerificationKey::new();

fn payment<const N: usize>() -> Result<BonsaiJoinSplitVerifier<N>, String> {
    Ok(BonsaiJoinSplitKey::new()?.into_verifier())
}

fn key_switch() -> Result<Verifier<'static>, String> {
    Ok(Verifier::KeySwitch {
        authorization: KEY_SWITCH_AUTHORIZATION_KEY
            .get(KeySwitchAuthKey::new)
            .map_err(|e| format!("key switch authorization: {e}"))?,
        validity: KEY_SWITCH_VALIDITY_KEY
            .get(KeySwitchValidityKey::new)
            .map_err(|e| format!("key switch validity: {e}"))?,
        orchard: ORCHARD_KEY_SWITCH_SPEND_KEY
            .get(KeySwitchOrchardKey::new)
            .map_err(|e| format!("Orchard key switch: {e}"))?,
    })
}

impl CheckedPqShielded<'_> {
    /// Prepare the six PQ shielded keys. This blocks the calling thread.
    /// A failed key can be retried on the next call.
    pub fn preload_verification_keys() -> Result<(), String> {
        BONSAI_PAYMENT_2X2_KEY
            .get(payment)
            .map_err(|e| format!("Bonsai 2x2: {e}"))?;
        BONSAI_PAYMENT_5X5_KEY
            .get(payment)
            .map_err(|e| format!("Bonsai 5x5: {e}"))?;
        SAPLING_WITHDRAWAL_KEY
            .get(SaplingRecoveryKey::compile)
            .map_err(|e| format!("Sapling withdrawal: {e}"))?;
        key_switch()?;
        Ok(())
    }

    fn payment_keys(&self) -> Result<Verifier<'static>, String> {
        let joins = self
            .signed()
            .tx
            .ironwood_joinsplits()
            .expect("checked payment")
            .joinsplits();
        let has = |shape| joins.iter().any(|js| js.shape() == Some(shape));
        Ok(Verifier::IronwoodPayment {
            two: has(JoinSplitShape::Payment2x2)
                .then(|| BONSAI_PAYMENT_2X2_KEY.get(payment))
                .transpose()?,
            five: has(JoinSplitShape::Payment5x5)
                .then(|| BONSAI_PAYMENT_5X5_KEY.get(payment))
                .transpose()?,
        })
    }

    /// Verify the proofs using the same signed payment and coins as the script checks.
    /// A separately decoded payment, even with the same effects, cannot supply its scripts.
    pub fn verify_prepared_payment(&self, payment: &PreparedPayment) -> Result<bool, String> {
        if !std::ptr::eq(self.signed().tx.as_ref(), payment.transaction()) {
            return Ok(false);
        }
        Ok(payment.verify_proofs(self.payment_keys()?))
    }

    /// Check all PQ shielded proofs. Supply the network's independently frozen Sapling
    /// root for withdrawals. A missing or different root fails the check.
    /// Errors indicate local key preparation failures. Activation, expiry,
    /// Orchard and Ironwood roots and spent notes still require chain state.
    ///
    /// Returns false for a payment with transparent inputs. Use
    /// [`Self::verify_with_coins`] for it.
    pub fn verify(&self, frozen_sapling_root: Option<[u8; 32]>) -> Result<bool, String> {
        self.verify_with_coins(frozen_sapling_root, &[], &[])
    }

    /// Check the proofs as [`Self::verify`] does, for a payment that can have transparent
    /// inputs. Its proofs commit to the legacy and PQ coins that these inputs spend, in
    /// input order. The caller checks the inputs' scripts and the transparent value pool delta.
    pub fn verify_with_coins(
        &self,
        frozen_sapling_root: Option<[u8; 32]>,
        coins: &[transparent::Output],
        pq_coins: &[transparent::PqOutput],
    ) -> Result<bool, String> {
        let tx = &self.signed().tx;
        let keys = match self.operation() {
            PqShieldedOperation::SaplingWithdrawal(_) => {
                let Some(frozen_root) = frozen_sapling_root else {
                    return Ok(false);
                };
                Verifier::SaplingWithdrawal {
                    sapling: SAPLING_WITHDRAWAL_KEY.get(SaplingRecoveryKey::compile)?,
                    frozen_root,
                    // As before, every Sapling withdrawal must prove key derivation.
                    pre_quantum_spend_limit: orchard::PreQuantumSpendLimit::from_zatoshis(0)
                        .expect("zero is a valid spend limit"),
                }
            }
            PqShieldedOperation::KeySwitch { .. } => key_switch()?,
            PqShieldedOperation::Payment(_) => self.payment_keys()?,
        };
        let coins = coins
            .iter()
            .map(TxOut::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("spent coin: {e}"))?;
        let pq_coins = pq_coins
            .iter()
            .map(PqTxOut::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("spent PQ coin: {e}"))?;
        Ok(tx.verify_pq_shielded_with_coins(keys, &coins, &pq_coins))
    }
}

struct VerificationKey<K> {
    value: OnceLock<K>,
    initializing: Mutex<()>,
}

impl<K: Send + 'static> VerificationKey<K> {
    const fn new() -> Self {
        Self {
            value: OnceLock::new(),
            initializing: Mutex::new(()),
        }
    }

    /// Local failures leave the key empty so the next caller can retry.
    fn get(&self, compile: fn() -> Result<K, String>) -> Result<&K, String> {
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
        CheckedPqShielded::preload_verification_keys().unwrap();

        assert!(BONSAI_PAYMENT_2X2_KEY.value.get().is_some());
        assert!(BONSAI_PAYMENT_5X5_KEY.value.get().is_some());
        assert!(SAPLING_WITHDRAWAL_KEY.value.get().is_some());
        assert!(ORCHARD_KEY_SWITCH_SPEND_KEY.value.get().is_some());
        assert!(KEY_SWITCH_AUTHORIZATION_KEY.value.get().is_some());
        assert!(KEY_SWITCH_VALIDITY_KEY.value.get().is_some());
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

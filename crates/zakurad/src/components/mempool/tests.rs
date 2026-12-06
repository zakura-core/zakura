use std::{pin::Pin, sync::Arc};

use chrono::Utc;
use proptest::prelude::*;
use tower::ServiceExt;

use super::{
    downloads::TransactionDownloadVerifyError, error::MempoolError, queue_source_log_label,
    storage::Storage, transaction_ban_peer, transaction_cooldown_peer,
    transaction_error_peer_log_label, ActiveState, InboundTxDownloads, Mempool, Request,
};
use crate::{
    components::sync::{RecentSyncLengths, SyncStatus},
    BoxError,
};
use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{self, Height},
    parameters::{Network, NetworkKind},
    transaction::{Transaction, UnminedTx, VerifiedUnminedTx},
    transparent::{self, Address},
};
use zakura_node_services::mempool::QueueSource;
use zakura_state::{ChainTipBlock, ChainTipSender};

mod boundary;
mod prop;
mod vector;

#[test]
fn legacy_queue_source_log_labels_require_explicit_opt_in() {
    let source = QueueSource::LegacySocket("192.0.2.1:8233".parse().expect("valid test socket"));

    assert_eq!(queue_source_log_label(&source, false), "legacy:redacted");
    assert_eq!(
        queue_source_log_label(&source, true),
        "legacy:192.0.2.1:8233"
    );

    let source = QueueSource::Zakura(vec![7, 8, 9]);
    assert_eq!(queue_source_log_label(&source, false), "zakura:[7, 8, 9]");
    assert_eq!(queue_source_log_label(&source, true), "zakura:[7, 8, 9]");
}

#[test]
fn transaction_error_peer_log_labels_require_explicit_opt_in() {
    let error = TransactionDownloadVerifyError::Invalid {
        error: zakura_consensus::error::TransactionError::WrongVersion,
        advertiser_addr: Some("192.0.2.1:8233".parse().expect("valid test socket")),
        tip_height: None,
        transaction_version: 4,
        transaction_network_upgrade: None,
        retried_after_tip_reset: false,
    };

    assert_eq!(
        transaction_error_peer_log_label(&error, false).as_deref(),
        Some("legacy:redacted")
    );
    assert_eq!(
        transaction_error_peer_log_label(&error, true).as_deref(),
        Some("legacy:192.0.2.1:8233")
    );
}

#[test]
fn lock_time_and_maturity_failures_start_no_cooldown() {
    use std::{collections::HashMap, sync::Arc};

    use chrono::{TimeZone, Utc};
    use zakura_chain::{
        block::Height,
        parameters::{Network, NetworkUpgrade},
        transaction::{Hash, LockTime},
    };
    use zakura_consensus::{error::TransactionError, transaction::check};

    let peer = "192.0.2.1:8233".parse().expect("valid test socket");
    let tip_height = Some(Height(100));
    let invalid = |error| TransactionDownloadVerifyError::Invalid {
        error,
        advertiser_addr: Some(peer),
        tip_height,
        transaction_version: 4,
        transaction_network_upgrade: None,
        retried_after_tip_reset: false,
    };

    assert_eq!(
        transaction_cooldown_peer(
            &invalid(TransactionError::Script(
                zakura_script::Error::ScriptInvalid
            )),
            tip_height,
            NetworkUpgrade::Nu6_3,
            None
        ),
        Some(peer)
    );

    // A spend of a coinbase output created at height 1, one block later.
    let outpoint = transparent::OutPoint::from_usize(Hash([0; 32]), 0);
    let spend = Arc::new(Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![transparent::Input::PrevOut {
            outpoint,
            unlock_script: transparent::Script::new(&[]),
            sequence: 0,
        }],
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    });
    let coinbase_utxo = transparent::Utxo::new(
        transparent::Output::new(Amount::zero(), transparent::Script::new(&[])),
        Height(1),
        true,
    );
    let immature_spend = check::tx_transparent_coinbase_spends_maturity(
        &Network::Mainnet,
        spend,
        Height(2),
        Arc::new(HashMap::new()),
        &HashMap::from([(outpoint, coinbase_utxo)]),
    )
    .expect_err("the coinbase output is immature at height 2");
    assert_eq!(
        transaction_cooldown_peer(
            &invalid(immature_spend.clone()),
            tip_height,
            NetworkUpgrade::Nu6_3,
            None
        ),
        None,
        "{immature_spend:?}"
    );

    // Checked against this node's tip, which can lag the peer's tip.
    let lock_times = [
        TransactionError::LockedUntilAfterBlockHeight(Height(100)),
        TransactionError::LockedUntilAfterBlockTime(
            Utc.timestamp_opt(1_700_000_000, 0)
                .single()
                .expect("valid test timestamp"),
        ),
    ];
    for error in lock_times {
        assert_ne!(error.mempool_misbehavior_score(), 0, "{error:?}");
        assert_eq!(
            transaction_cooldown_peer(
                &invalid(error.clone()),
                tip_height,
                NetworkUpgrade::Nu6_3,
                None
            ),
            None,
            "{error:?}"
        );
    }

    // Unattributed failures start nothing.
    let unattributed = |error| TransactionDownloadVerifyError::Invalid {
        error,
        advertiser_addr: None,
        tip_height,
        transaction_version: 4,
        transaction_network_upgrade: None,
        retried_after_tip_reset: false,
    };
    assert_eq!(
        transaction_cooldown_peer(
            &unattributed(TransactionError::Script(
                zakura_script::Error::ScriptInvalid
            )),
            tip_height,
            NetworkUpgrade::Nu6_3,
            None
        ),
        None
    );
    assert_eq!(
        transaction_ban_peer(
            &unattributed(TransactionError::WrongVersion),
            &Network::Mainnet
        ),
        None
    );
}

#[test]
fn unshielded_coinbase_spends_ban_the_peer() {
    use std::{collections::HashMap, sync::Arc};

    use zakura_chain::{
        parameters::{Network, NetworkUpgrade},
        transaction::{Hash, LockTime},
    };
    use zakura_consensus::transaction::check;

    // A mature spend of a coinbase output to a transparent output.
    let outpoint = transparent::OutPoint::from_usize(Hash([0; 32]), 0);
    let output = transparent::Output::new(Amount::zero(), transparent::Script::new(&[]));
    let spend = Arc::new(Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![transparent::Input::PrevOut {
            outpoint,
            unlock_script: transparent::Script::new(&[]),
            sequence: 0,
        }],
        outputs: vec![output.clone()],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    });
    let coinbase_utxo = transparent::Utxo::new(output, Height(1), true);
    let error = check::tx_transparent_coinbase_spends_maturity(
        &Network::Mainnet,
        spend,
        Height(1_000),
        Arc::new(HashMap::new()),
        &HashMap::from([(outpoint, coinbase_utxo)]),
    )
    .expect_err("a coinbase output cannot be spent to a transparent output");

    let peer = "192.0.2.1:8233".parse().expect("valid test socket");
    let tip_height = Some(Height(999));
    let failure = TransactionDownloadVerifyError::Invalid {
        error: error.clone(),
        advertiser_addr: Some(peer),
        tip_height,
        transaction_version: 5,
        transaction_network_upgrade: None,
        retried_after_tip_reset: false,
    };
    assert_eq!(
        transaction_ban_peer(&failure, &Network::Mainnet),
        Some(peer),
        "{error:?}"
    );
    assert_eq!(
        transaction_cooldown_peer(&failure, tip_height, NetworkUpgrade::Nu6_3, None),
        None
    );
}

impl Mempool {
    /// Get the storage field of the mempool for testing purposes.
    pub fn storage(&mut self) -> &mut Storage {
        match &mut self.active_state {
            ActiveState::Disabled => panic!("mempool must be enabled"),
            ActiveState::Enabled { storage, .. } => storage,
        }
    }

    /// Get the transaction downloader of the mempool for testing purposes.
    pub fn tx_downloads(&self) -> &Pin<Box<InboundTxDownloads>> {
        match &self.active_state {
            ActiveState::Disabled => panic!("mempool must be enabled"),
            ActiveState::Enabled { tx_downloads, .. } => tx_downloads,
        }
    }

    /// Enable the mempool by pretending the synchronization is close to the tip.
    ///
    /// Requires a chain tip action to enable the mempool before the future resolves.
    pub async fn enable(&mut self, recent_syncs: &mut RecentSyncLengths) {
        // Most mempool tests use old fixed chain vectors and only need an
        // active mempool. Keep those tests independent from wall-clock tip
        // estimates; dedicated tests cover the non-debug activation gate.
        self.debug_enable_at_height = Some(Height(0));
        // Pretend we're close to tip
        SyncStatus::sync_close_to_tip(recent_syncs);
        // Make a dummy request to poll the mempool and make it enable itself
        self.dummy_call().await;
    }

    /// Replace the mempool's chain tip with a tip whose block time is now.
    ///
    /// The mempool only starts peer cooldowns while the estimated distance to
    /// the network tip is small, and the old fixed chain vectors are always far
    /// behind. Keep the returned sender alive for as long as the mempool runs.
    pub fn use_current_chain_tip(&mut self, network: &Network) -> ChainTipSender {
        let (mut chain_tip_sender, latest_chain_tip, chain_tip_change) =
            ChainTipSender::new(None, network);
        chain_tip_sender.set_finalized_tip(Some(ChainTipBlock {
            hash: block::Hash([1; 32]),
            height: self
                .chain_tip_change
                .best_tip_height()
                .expect("test state has a tip"),
            time: Utc::now(),
            transactions: Vec::new(),
            transaction_hashes: Arc::new([]),
            previous_block_hash: block::Hash([0; 32]),
        }));

        self.latest_chain_tip = latest_chain_tip;
        self.chain_tip_change = chain_tip_change;

        chain_tip_sender
    }

    /// Pretend the synchronization is far from the tip and poll the mempool.
    async fn sync_far_from_tip(&mut self, recent_syncs: &mut RecentSyncLengths) {
        // Pretend we're far from the tip
        SyncStatus::sync_far_from_tip(recent_syncs);
        // Make a dummy request to poll the mempool.
        self.dummy_call().await;
    }

    /// Perform a dummy service call so that `poll_ready` is called.
    pub async fn dummy_call(&mut self) {
        self.oneshot(Request::CheckForVerifiedTransactions)
            .await
            .expect("unexpected failure when checking for verified transactions");
    }
}

/// Helper trait to extract the [`MempoolError`] from a [`BoxError`].
pub trait UnboxMempoolError {
    /// Extract and unbox the [`MempoolError`] stored inside `self`.
    ///
    /// # Panics
    ///
    /// If the `boxed_error` is not a boxed [`MempoolError`].
    fn unbox_mempool_error(self) -> MempoolError;
}

impl UnboxMempoolError for MempoolError {
    fn unbox_mempool_error(self) -> MempoolError {
        self
    }
}

impl UnboxMempoolError for BoxError {
    fn unbox_mempool_error(self) -> MempoolError {
        self.downcast::<MempoolError>()
            .expect("error is not an expected `MempoolError`")
            // TODO: use `Box::into_inner` when it becomes stabilized.
            .as_ref()
            .clone()
    }
}

impl<T, E> UnboxMempoolError for Result<T, E>
where
    E: UnboxMempoolError,
{
    fn unbox_mempool_error(self) -> MempoolError {
        match self {
            Ok(_) => panic!("expected a mempool error, but got a success instead"),
            Err(error) => error.unbox_mempool_error(),
        }
    }
}

/// Returns a [`VerifiedUnminedTx`] strategy adjusted to pass standardness.
pub fn standard_verified_unmined_tx_strategy() -> BoxedStrategy<VerifiedUnminedTx> {
    any::<Transaction>()
        .prop_map(|mut transaction| {
            standardize_transaction(&mut transaction);

            let unmined_tx = UnminedTx::from(transaction);
            let miner_fee = unmined_tx.conventional_fee();

            VerifiedUnminedTx::new(unmined_tx, miner_fee, 0, 0, std::sync::Arc::new(vec![]))
                .expect("standardized transaction should pass ZIP-317 checks")
        })
        .boxed()
}

/// Adjusts transaction data to pass mempool standardness checks.
pub fn standardize_transaction(transaction: &mut Transaction) {
    match transaction {
        Transaction::V2 { joinsplit_data, .. } | Transaction::V3 { joinsplit_data, .. } => {
            *joinsplit_data = None;
        }
        Transaction::V4 { joinsplit_data, .. } => *joinsplit_data = None,
        Transaction::V1 { .. }
        | Transaction::V5 { .. }
        | Transaction::V6 { .. }
        | Transaction::V7 { .. } => {}
    }

    let lock_script = standard_lock_script();
    let output_value = Amount::<NonNegative>::try_from(10_000).expect("valid amount");

    for input in transaction.inputs_mut() {
        if let transparent::Input::PrevOut { unlock_script, .. } = input {
            *unlock_script = transparent::Script::new(&[]);
        }
    }

    for output in transaction.outputs_mut() {
        output.lock_script = lock_script.clone();
        output.value = output_value;
    }
}

fn standard_lock_script() -> transparent::Script {
    Address::from_pub_key_hash(NetworkKind::Mainnet, [0u8; 20]).script()
}

/// A recorder that keeps each counter's total and each gauge's last value,
/// by name and labels, so a test can read what a pool emitted.
#[derive(Clone, Default)]
pub(super) struct Readings(Arc<std::sync::Mutex<std::collections::BTreeMap<String, f64>>>);

/// One counter or gauge of [`Readings`].
struct Reading {
    readings: Readings,
    key: String,
}

impl Readings {
    /// The value recorded under `key`, the metric's name followed by its
    /// labels as `{label=value,...}`.
    pub(super) fn get(&self, key: &str) -> Option<f64> {
        self.0
            .lock()
            .expect("no test panics holding it")
            .get(key)
            .copied()
    }

    /// Records `value` under `key`, adding it if `add`, or replacing it.
    fn record(&self, key: &str, value: f64, add: bool) {
        let mut readings = self.0.lock().expect("no test panics holding it");
        let entry = readings.entry(key.to_owned()).or_default();
        *entry = if add { *entry + value } else { value };
    }

    /// `key`'s name and labels, as [`Self::get`] reads them.
    fn name(key: &metrics::Key) -> String {
        let labels: Vec<String> = key
            .labels()
            .map(|label| format!("{}={}", label.key(), label.value()))
            .collect();
        if labels.is_empty() {
            key.name().to_owned()
        } else {
            format!("{}{{{}}}", key.name(), labels.join(","))
        }
    }
}

impl metrics::CounterFn for Reading {
    /// Adds `value` to the counter.
    fn increment(&self, value: u64) {
        // Test counts are far below where `f64` loses precision.
        self.readings.record(&self.key, value as f64, true);
    }

    /// Sets the counter to `value`.
    fn absolute(&self, value: u64) {
        // Test counts are far below where `f64` loses precision.
        self.readings.record(&self.key, value as f64, false);
    }
}

impl metrics::GaugeFn for Reading {
    /// Adds `value` to the gauge.
    fn increment(&self, value: f64) {
        self.readings.record(&self.key, value, true);
    }

    /// Subtracts `value` from the gauge.
    fn decrement(&self, value: f64) {
        self.readings.record(&self.key, -value, true);
    }

    /// Sets the gauge to `value`.
    fn set(&self, value: f64) {
        self.readings.record(&self.key, value, false);
    }
}

impl metrics::Recorder for Readings {
    /// Keeps no descriptions.
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    /// Keeps no descriptions.
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    /// Keeps no descriptions.
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    /// A counter that records under `key`.
    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        metrics::Counter::from_arc(Arc::new(Reading {
            readings: self.clone(),
            key: Self::name(key),
        }))
    }

    /// A gauge that records under `key`.
    fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::from_arc(Arc::new(Reading {
            readings: self.clone(),
            key: Self::name(key),
        }))
    }

    /// Histograms are not read.
    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

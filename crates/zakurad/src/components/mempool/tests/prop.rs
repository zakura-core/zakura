//! Randomised property tests for the mempool.

#![allow(clippy::unwrap_in_result)]

use std::{env, fmt, sync::Arc};

use proptest::strategy::ValueTree;
use proptest::{collection::vec, prelude::*};
use proptest_derive::Arbitrary;

use chrono::{Duration, Utc};
use tokio::time;
use tower::{
    buffer::Buffer,
    util::{BoxCloneService, BoxCloneSyncService, BoxService},
};

use zakura_chain::{
    block::{self, Block},
    fmt::{DisplayToDebug, TypeNameToDebug},
    parameters::{Network, NetworkUpgrade},
    serialization::ZcashDeserializeInto,
    transaction::VerifiedUnminedTx,
};
use zakura_consensus::{error::TransactionError, transaction as tx};
use zakura_network as zn;
use zakura_state::{self as zs, ChainTipBlock, ChainTipSender};
use zakura_test::mock_service::{MockService, PropTestAssertion};
use zs::CheckpointVerifiedBlock;

use crate::components::{
    mempool::tests::standard_verified_unmined_tx_strategy,
    mempool::{
        config::Config, downloads::TransactionDownloadVerifyError, transaction_ban_peer,
        transaction_cooldown_peer, Mempool, MAX_ESTIMATED_DISTANCE_TO_ENABLE,
    },
    sync::{RecentSyncLengths, SyncStatus},
};

/// A [`MockService`] representing the network service.
type MockPeerSet = MockService<zn::Request, zn::Response, PropTestAssertion>;

/// A [`MockService`] representing the Zebra state service.
type MockState = MockService<zs::ReadRequest, zs::ReadResponse, PropTestAssertion>;

/// A [`MockService`] representing the retained read-write state service.
type MockStateGuard = MockService<zs::Request, zs::Response, PropTestAssertion>;

/// A [`MockService`] representing the Zebra transaction verifier service.
type MockTxVerifier = MockService<tx::Request, tx::Response, PropTestAssertion, TransactionError>;

const CHAIN_LENGTH: usize = 5;

const DEFAULT_MEMPOOL_PROPTEST_CASES: u32 = 8;

fn standard_verified_unmined_tx_display_strategy(
) -> BoxedStrategy<DisplayToDebug<VerifiedUnminedTx>> {
    standard_verified_unmined_tx_strategy()
        .prop_map(DisplayToDebug)
        .boxed()
}

proptest! {
    // The mempool tests can generate very verbose logs, so we use fewer cases by
    // default. Set the PROPTEST_CASES env var to override this default.
    #![proptest_config(proptest::test_runner::Config::with_cases(env::var("PROPTEST_CASES")
                                          .ok()
                                          .and_then(|v| v.parse().ok())
                                          .unwrap_or(DEFAULT_MEMPOOL_PROPTEST_CASES)))]

    /// Test if the mempool storage is cleared on a chain reset.
    #[test]
    fn storage_is_cleared_on_single_chain_reset(
        network in any::<Network>(),
        transaction in standard_verified_unmined_tx_display_strategy(),
        chain_tip in any::<DisplayToDebug<ChainTipBlock>>(),
    ) {
        let (runtime, _init_guard) = zakura_test::init_async();

        runtime.block_on(async move {
            let (
                mut mempool,
                _peer_set,
                _state_service,
                _state_guard,
                _tx_verifier,
                mut recent_syncs,
                mut chain_tip_sender,
            ) = setup(&network);

            time::pause();

            mempool.enable(&mut recent_syncs).await;

            // Insert a dummy transaction.
            mempool
                .storage()
                .insert(transaction.0, Vec::new(), None)
                .expect("Inserting a transaction should succeed");

            // The first call to `poll_ready` shouldn't clear the storage yet.
            mempool.dummy_call().await;

            prop_assert_eq!(mempool.storage().transaction_count(), 1);

            // Simulate a chain reset.
            chain_tip_sender.set_finalized_tip(chain_tip.0);

            // This time a call to `poll_ready` should clear the storage.
            mempool.dummy_call().await;

            prop_assert_eq!(mempool.storage().transaction_count(), 0);

            // The services might or might not get requests,
            // depending on how many transactions get re-queued, and if they need downloading.

            Ok(())
        })?;
    }

    /// Test if the mempool storage is cleared on multiple chain resets.
    #[test]
    fn storage_is_cleared_on_multiple_chain_resets(
        network in any::<Network>(),
        mut previous_chain_tip in any::<DisplayToDebug<ChainTipBlock>>(),
        mut transactions in vec(standard_verified_unmined_tx_display_strategy(), 0..CHAIN_LENGTH),
        fake_chain_tips in vec(any::<TypeNameToDebug<FakeChainTip>>(), 0..CHAIN_LENGTH),
    ) {
        let (runtime, _init_guard) = zakura_test::init_async();

        runtime.block_on(async move {
            let (
                mut mempool,
                _peer_set,
                _state_service,
                _state_guard,
                _tx_verifier,
                mut recent_syncs,
                mut chain_tip_sender,
            ) = setup(&network);

            time::pause();

            mempool.enable(&mut recent_syncs).await;

            // Set the initial chain tip.
            chain_tip_sender.set_best_non_finalized_tip(previous_chain_tip.0.clone());

            // Call the mempool so that it is aware of the initial chain tip.
            mempool.dummy_call().await;

            for (fake_chain_tip, transaction) in fake_chain_tips.iter().zip(transactions.iter_mut()) {
                // Obtain a new chain tip based on the previous one.
                let chain_tip = fake_chain_tip.to_chain_tip_block(&previous_chain_tip, &network);

                // Adjust the transaction expiry height based on the new chain
                // tip height so that the mempool does not evict the transaction
                // when there is a chain growth.
                if let Some(expiry_height) = transaction.transaction.transaction().expiry_height() {
                    if chain_tip.height >= expiry_height {
                        let mut tmp_tx = transaction
                            .transaction
                            .transaction()
                            .as_ref()
                            .clone();

                        // Set a new expiry height that is greater than the
                        // height of the current chain tip.
                        *tmp_tx.expiry_height_mut() = block::Height(chain_tip.height.0 + 1);
                        transaction.transaction = tmp_tx.into();
                    }
                }

                // Insert the dummy transaction into the mempool.
                mempool
                    .storage()
                    .insert(transaction.0.clone(), Vec::new(), None)
                    .expect("Inserting a transaction should succeed");

                // Set the new chain tip.
                chain_tip_sender.set_best_non_finalized_tip(chain_tip.clone());

                // Call the mempool so that it is aware of the new chain tip.
                mempool.dummy_call().await;

                match fake_chain_tip.0 {
                    FakeChainTip::Grow(_) => {
                        // The mempool should not be empty because we had a regular chain growth.
                        prop_assert_ne!(mempool.storage().transaction_count(), 0);
                    }

                    FakeChainTip::Reset(_) => {
                        // The mempool should be empty because we had a chain tip reset.
                        prop_assert_eq!(mempool.storage().transaction_count(), 0);
                    },
                }

                // Remember the current chain tip so that the next one can refer to it.
                previous_chain_tip = chain_tip.into();
            }

            // The services might or might not get requests,
            // depending on how many transactions get re-queued, and if they need downloading.

            Ok(())
        })?;
    }

    /// Test if the mempool storage is kept if legacy sync status falls behind.
    #[test]
    fn storage_is_kept_if_legacy_sync_status_falls_behind(
        network in any::<Network>(),
        transaction in standard_verified_unmined_tx_strategy(),
    ) {
        let (runtime, _init_guard) = zakura_test::init_async();

        runtime.block_on(async move {
            let (
                mut mempool,
                mut peer_set,
                mut state_service,
                mut state_guard,
                mut tx_verifier,
                mut recent_syncs,
                _chain_tip_sender,
            ) = setup(&network);

            time::pause();

            mempool.enable(&mut recent_syncs).await;

            // Insert a dummy transaction.
            mempool
                .storage()
                .insert(transaction, Vec::new(), None)
                .expect("Inserting a transaction should succeed");

            // The first call to `poll_ready` shouldn't clear the storage yet.
            mempool.dummy_call().await;

            prop_assert_eq!(mempool.storage().transaction_count(), 1);

            // Simulate legacy sync discovery reporting a large gap. That signal
            // can be caused by lower-work forks or incompatible peers, so it
            // should not shut down an already-active mempool.
            mempool.sync_far_from_tip(&mut recent_syncs).await;

            // This time a call to `poll_ready` should keep the storage.
            mempool.dummy_call().await;

            prop_assert_eq!(mempool.storage().transaction_count(), 1);

            peer_set.expect_no_requests().await?;
            state_service.expect_no_requests().await?;
            state_guard.expect_no_requests().await?;
            tx_verifier.expect_no_requests().await?;

            Ok(())
        })?;
    }
}

/// Enough cases to generate every error variant. The check is cheap.
const ERROR_VARIANT_CASES: u32 = 2048;

/// The stack size of the threads that run the [`TransactionError`] property tests.
///
/// The derived strategy nests a union for each group of variants, and in debug builds
/// generating a value from those nested unions takes large stack frames. The enum has
/// outgrown the default 2 MiB test thread stack.
const ERROR_STRATEGY_STACK_SIZE: usize = 16 * 1024 * 1024;

/// Runs `test` on a thread with [`ERROR_STRATEGY_STACK_SIZE`] bytes of stack.
fn with_error_strategy_stack(test: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(ERROR_STRATEGY_STACK_SIZE)
        .spawn(test)
        .expect("the test thread spawns")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

/// Checks that every failure with a mempool misbehavior score bans the
/// relaying peer, except the failures in [`is_scored_but_never_bans`], and
/// that the failures in [`is_unscored_but_bans`] also ban.
///
/// The strategy skips script and signature errors.
/// `upgrade_dependent_failures_ban_only_v5_and_later` covers them.
#[test]
fn scored_failures_ban_unless_they_depend_on_the_tip() {
    with_error_strategy_stack(|| {
        proptest!(
            ProptestConfig::with_cases(ERROR_VARIANT_CASES),
            |(error in any::<TransactionError>())| {
                let peer = zn::PeerSocketAddr::from(([203, 0, 113, 7], 8233));
                let failure = TransactionDownloadVerifyError::Invalid {
                    error: error.clone(),
                    advertiser_addr: Some(peer),
                    tip_height: Some(block::Height(100)),
                    transaction_version: 5,
                    transaction_network_upgrade: None,
                    retried_after_tip_reset: false,
                };

                let should_ban = (error.mempool_misbehavior_score() != 0
                    && !is_scored_but_never_bans(&error))
                    || is_unscored_but_bans(&error);
                prop_assert_eq!(
                    transaction_ban_peer(&failure),
                    should_ban.then_some(peer),
                    "{:?}",
                    error
                );
            }
        );
    });
}

/// Cooldowns only replace failures that the previous mempool policy banned.
#[test]
fn cooldowns_only_replace_previous_bans() {
    with_error_strategy_stack(|| {
        proptest!(
            ProptestConfig::with_cases(ERROR_VARIANT_CASES),
            |(error in any::<TransactionError>())| {
                for transaction_version in [4, 5, 6, 7] {
                    let failure = TransactionDownloadVerifyError::Invalid {
                        error: error.clone(),
                        advertiser_addr: Some(zn::PeerSocketAddr::from(([203, 0, 113, 7], 8233))),
                        tip_height: Some(block::Height(100)),
                        transaction_version,
                        transaction_network_upgrade: None,
                        retried_after_tip_reset: false,
                    };

                    if transaction_cooldown_peer(
                        &failure,
                        Some(block::Height(100)),
                        NetworkUpgrade::Nu7,
                        None,
                    )
                    .is_some()
                    {
                        prop_assert_ne!(error.mempool_misbehavior_score(), 0, "{:?}", error);
                        // The previous mempool policy exempted these despite their score.
                        prop_assert!(
                            !matches!(
                                error,
                                TransactionError::WrongConsensusBranchId
                                    | TransactionError::WrongConsensusBranchIdNu6_3GracePeriod
                                    | TransactionError::LockedUntilAfterBlockHeight(_)
                                    | TransactionError::LockedUntilAfterBlockTime(_)
                            ),
                            "{:?}",
                            error
                        );
                    }
                }
            }
        );
    });
}

/// Returns true for failures that have a mempool misbehavior score but never
/// ban the relaying peer.
fn is_scored_but_never_bans(error: &TransactionError) -> bool {
    use TransactionError::*;

    matches!(
        error,
        // These rules depend on the tip's height, time, or network upgrade.
        WrongConsensusBranchId
            | MissingConsensusBranchId
            | DisabledAddToSproutPool
            | OrchardAfterRecoveryActivation
            | SaplingAfterRecoveryActivation
            | IronwoodAfterRecoveryActivation
            | RecoveryNotActive
            | LockedUntilAfterBlockHeight(_)
            | LockedUntilAfterBlockTime(_)
            | ImmatureTransparentCoinbaseSpend { .. }
            // Only block verification returns these.
            | CoinbasePosition
            | CoinbaseAfterFirst
            | CoinbaseHasJoinSplit
            | CoinbaseHasSpend
            | CoinbaseHasOutputPreHeartwood
            | CoinbaseHasEnableSpendsOrchard
            | CoinbaseHasEnableSpendsIronwood
            | CoinbaseHasOrchardShieldedData
            | CoinbaseHasSaplingOutputs
            | CoinbaseHasTransparentInput
            | V7CoinbaseFeeRemovesValue
            | CoinbaseOutputsNotDecryptable
            | CoinbaseExpiryBlockHeight { .. }
            | Subsidy(_)
    )
}

/// Returns true for failures that have no mempool misbehavior score but ban the
/// relaying peer, because they only depend on the transaction.
fn is_unscored_but_bans(error: &TransactionError) -> bool {
    use TransactionError::*;

    matches!(
        error,
        DuplicateTransparentSpend(_)
            | DuplicateSproutNullifier(_)
            | DuplicateSaplingNullifier(_)
            | DuplicateOrchardNullifier(_)
            | DuplicateIronwoodNullifier(_)
            | MaximumExpiryHeight { .. }
    )
}

#[tokio::test]
async fn mempool_waits_for_estimated_tip_distance_when_sync_lengths_are_small() {
    let network = Network::Mainnet;
    let (
        mut mempool,
        _peer_set,
        _state_service,
        _state_guard,
        _tx_verifier,
        mut recent_syncs,
        mut chain_tip_sender,
    ) = setup(&network);

    chain_tip_sender.set_finalized_tip(Some(chain_tip_with_estimated_distance(
        &network,
        MAX_ESTIMATED_DISTANCE_TO_ENABLE + 1,
        1,
    )));

    SyncStatus::sync_close_to_tip(&mut recent_syncs);
    mempool.dummy_call().await;

    assert!(
        !mempool.is_enabled(),
        "mempool must stay disabled when the syncer looks caught up but the tip estimate is far"
    );
}

#[tokio::test]
async fn mempool_enables_and_disables_using_estimated_tip_distance_hysteresis() {
    let network = Network::Mainnet;
    let (
        mut mempool,
        _peer_set,
        _state_service,
        _state_guard,
        _tx_verifier,
        mut recent_syncs,
        mut chain_tip_sender,
    ) = setup(&network);
    let between_thresholds = MAX_ESTIMATED_DISTANCE_TO_ENABLE + 1;
    let beyond_disable_threshold = i64::from(zs::MAX_BLOCK_REORG_HEIGHT) + 1;

    chain_tip_sender.set_finalized_tip(Some(chain_tip_with_estimated_distance(&network, 0, 1)));

    SyncStatus::sync_close_to_tip(&mut recent_syncs);
    mempool.dummy_call().await;
    assert!(mempool.is_enabled());

    chain_tip_sender.set_finalized_tip(Some(chain_tip_with_estimated_distance(
        &network,
        between_thresholds,
        2,
    )));

    mempool.dummy_call().await;
    assert!(
        mempool.is_enabled(),
        "an active mempool must stay enabled until the estimate exceeds the reorg window"
    );

    chain_tip_sender.set_finalized_tip(Some(chain_tip_with_estimated_distance(
        &network,
        beyond_disable_threshold,
        3,
    )));

    mempool.dummy_call().await;
    assert!(
        !mempool.is_enabled(),
        "mempool must disable after the estimated tip distance exceeds the reorg window"
    );

    chain_tip_sender.set_finalized_tip(Some(chain_tip_with_estimated_distance(
        &network,
        between_thresholds,
        4,
    )));

    mempool.dummy_call().await;
    assert!(
        !mempool.is_enabled(),
        "a disabled mempool must stay disabled until the estimate is within the enable threshold"
    );
}

fn genesis_chain_tip() -> Option<ChainTipBlock> {
    zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into::<Arc<Block>>()
        .map(CheckpointVerifiedBlock::from)
        .map(ChainTipBlock::from)
        .ok()
}

#[tokio::test]
async fn sparse_testnet_mempool_stays_enabled() {
    for network in [
        Network::new_default_testnet(),
        Network::new_regtest(Default::default()),
    ] {
        let (mut mempool, _peers, _state, _guard, _verifier, mut syncs, _tip_sender) =
            setup(&network);
        SyncStatus::sync_close_to_tip(&mut syncs);
        mempool.dummy_call().await;
        assert!(
            mempool.is_enabled(),
            "an old testnet tip must allow activation"
        );
        SyncStatus::sync_far_from_tip(&mut syncs);
        mempool.dummy_call().await;
        assert!(
            mempool.is_enabled(),
            "an old testnet tip must not disable the mempool"
        );
    }
}

#[tokio::test]
async fn activation_uses_the_decision_that_consumed_the_tip() {
    let network = Network::Mainnet;
    let (mut mempool, _peers, _state, _guard, _verifier, mut syncs, mut tip_sender) =
        setup(&network);
    tip_sender.set_finalized_tip(Some(chain_tip_with_estimated_distance(&network, 0, 1)));
    SyncStatus::sync_close_to_tip(&mut syncs);
    let should_start = mempool.is_caught_up_to_start();
    assert!(should_start);
    let action = mempool.chain_tip_change.last_tip_change();
    SyncStatus::sync_far_from_tip(&mut syncs);
    assert!(mempool.update_state(action.as_ref(), should_start));
    assert!(mempool.is_enabled());
    SyncStatus::sync_close_to_tip(&mut syncs);
    mempool.dummy_call().await;
    assert!(mempool.is_enabled());
}

#[tokio::test]
async fn disabling_mempool_notifies_subscribers() {
    let network = Network::Mainnet;
    let (mut mempool, _peers, _state, _guard, _verifier, mut syncs, mut tip_sender) =
        setup(&network);
    tip_sender.set_finalized_tip(Some(chain_tip_with_estimated_distance(&network, 0, 1)));
    SyncStatus::sync_close_to_tip(&mut syncs);
    mempool.dummy_call().await;

    let mut runner = proptest::test_runner::TestRunner::deterministic();
    let transaction = standard_verified_unmined_tx_strategy()
        .new_tree(&mut runner)
        .expect("test transaction can be generated")
        .current();
    let tx_id = transaction.transaction.id();
    mempool
        .storage()
        .insert(transaction, Vec::new(), None)
        .expect("test transaction is accepted");
    let mut subscriber = mempool.transaction_sender.subscribe();
    tip_sender.set_finalized_tip(Some(chain_tip_with_estimated_distance(
        &network,
        i64::from(zs::MAX_BLOCK_REORG_HEIGHT) + 1,
        2,
    )));
    mempool.dummy_call().await;
    assert!(!mempool.is_enabled());
    assert_eq!(
        subscriber
            .try_recv()
            .expect("disable emits an invalidation"),
        zakura_node_services::mempool::MempoolChange::invalidated([tx_id].into())
    );
    mempool.dummy_call().await;
    assert!(
        subscriber.try_recv().is_err(),
        "disable emits only one invalidation"
    );
}

fn chain_tip_with_estimated_distance(
    network: &Network,
    distance: block::HeightDiff,
    hash_byte: u8,
) -> ChainTipBlock {
    let mut tip = genesis_chain_tip().expect("genesis chain tip should deserialize");
    tip.height = block::Height(3_000_000 + u32::from(hash_byte));
    tip.hash = block::Hash([hash_byte; 32]);
    tip.previous_block_hash = block::Hash([hash_byte.saturating_sub(1); 32]);

    let target_spacing = NetworkUpgrade::target_spacing_for_height(network, tip.height);
    let distance_i32 = i32::try_from(distance).expect("test distance fits in i32");
    tip.time = Utc::now() - target_spacing * distance_i32;

    tip
}

/// Create a new [`Mempool`] instance using mocked services.
fn setup(
    network: &Network,
) -> (
    Mempool,
    MockPeerSet,
    MockState,
    MockStateGuard,
    MockTxVerifier,
    RecentSyncLengths,
    ChainTipSender,
) {
    let peer_set = MockService::build().for_prop_tests();
    let state_service = MockService::build().for_prop_tests();
    let state_guard = MockService::build().for_prop_tests();
    let tx_verifier = MockService::build().for_prop_tests();

    let (sync_status, recent_syncs) = SyncStatus::new();
    let (mut chain_tip_sender, latest_chain_tip, chain_tip_change) =
        ChainTipSender::new(None, network);

    let (mempool, mempool_transaction_subscriber) = Mempool::new(
        &Config {
            tx_cost_limit: 160_000_000,
            ..Default::default()
        },
        false,
        BoxCloneSyncService::new(Buffer::new(BoxService::new(peer_set.clone()), 1)),
        Buffer::new(BoxService::new(state_guard.clone()), 1),
        BoxCloneService::new(state_service.clone()),
        Buffer::new(BoxService::new(tx_verifier.clone()), 1),
        sync_status,
        latest_chain_tip,
        chain_tip_change,
        crate::components::test_misbehavior::reporter(),
        Vec::new(),
        zn::UnconditionalPeers::default(),
    );

    let mut transaction_receiver = mempool_transaction_subscriber.subscribe();
    tokio::spawn(async move { while transaction_receiver.recv().await.is_ok() {} });

    // sends a fake chain tip so that the mempool can be enabled
    chain_tip_sender.set_finalized_tip(genesis_chain_tip());

    (
        mempool,
        peer_set,
        state_service,
        state_guard,
        tx_verifier,
        recent_syncs,
        chain_tip_sender,
    )
}

/// A helper enum for simulating either a chain reset or growth.
#[derive(Arbitrary, Clone, Debug, Eq, PartialEq)]
enum FakeChainTip {
    Grow(ChainTipBlock),
    Reset(ChainTipBlock),
}

impl fmt::Display for FakeChainTip {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (mut f, inner) = match self {
            FakeChainTip::Grow(inner) => (f.debug_tuple("FakeChainTip::Grow"), inner),
            FakeChainTip::Reset(inner) => (f.debug_tuple("FakeChainTip::Reset"), inner),
        };

        f.field(&inner).finish()
    }
}

impl FakeChainTip {
    /// Returns a new [`ChainTipBlock`] placed on top of the previous block if
    /// the chain is supposed to grow. Otherwise returns a [`ChainTipBlock`]
    /// that does not reference the previous one.
    fn to_chain_tip_block(&self, previous: &ChainTipBlock, network: &Network) -> ChainTipBlock {
        match self {
            Self::Grow(chain_tip_block) => {
                let height = block::Height(previous.height.0 + 1);
                let target_spacing = NetworkUpgrade::target_spacing_for_height(network, height);

                let mock_block_time_delta = Duration::seconds(
                    previous.time.timestamp() % (2 * target_spacing.num_seconds()),
                );

                ChainTipBlock {
                    hash: chain_tip_block.hash,
                    height,
                    time: previous.time + mock_block_time_delta,
                    transactions: chain_tip_block.transactions.clone(),
                    transaction_hashes: chain_tip_block.transaction_hashes.clone(),
                    previous_block_hash: previous.hash,
                }
            }

            Self::Reset(chain_tip_block) => chain_tip_block.clone(),
        }
    }
}

//! Tests of what the mempool does when the best chain moves to another branch across the height that
//! activates post-quantum recovery, see `docs/design/pq-recovery-trees.md`.

use std::sync::Arc;

use chrono::Utc;
use tower::{
    buffer::Buffer,
    service_fn,
    util::{BoxCloneService, BoxCloneSyncService, BoxService},
    ServiceExt,
};

use zakura_chain::{
    amount::Amount,
    block::{self, Height},
    chain_tip::ChainTip,
    parameters::{testnet, Network},
    transaction::{UnminedTx, VerifiedUnminedTx},
};
use zakura_consensus::transaction::{self as tx, check};
use zakura_network as zn;
use zakura_state::{self as zs, ChainTipBlock, ChainTipSender, LatestChainTip};

use crate::{
    components::{
        mempool::{Config, Mempool, Request, Response},
        sync::SyncStatus,
        test_misbehavior,
    },
    BoxError,
};

const ACTIVATION: Height = Height(10);

/// A branch switch across the activation of recovery is not a step to the next block, and it can skip
/// the block before activation. The mempool must still verify its transactions for the new height, and
/// must forget what it refused for the old one.
#[tokio::test]
async fn a_reorg_across_recovery_activation_verifies_orchard_transactions_again() {
    let _init_guard = zakura_test::init();
    let parameters = testnet::Parameters::new_regtest(Default::default())
        .expect("the default Regtest parameters are valid")
        .with_recovery_activation_height(ACTIVATION)
        .expect("these are Regtest parameters");
    let network = Network::new_configured_testnet(parameters);
    let orchard_tx = Network::Mainnet
        .unmined_transactions_in_blocks(..)
        .find(|tx| tx.transaction.transaction().has_standard_orchard_bundle())
        .expect("the test blocks have an Orchard transaction")
        .transaction;
    let id = orchard_tx.id();

    let (mut chain, latest_chain_tip, chain_tip_change) = ChainTipSender::new(None, &network);
    let (sync_status, mut recent_syncs) = SyncStatus::new();
    let (mut mempool, changes) = Mempool::new(
        &Config::default(),
        false,
        BoxCloneSyncService::new(service_fn(|_: zn::Request| async {
            Err::<zn::Response, BoxError>("the transaction is not downloaded".into())
        })),
        Buffer::new(
            BoxService::new(service_fn(|_: zs::Request| async {
                Err::<zs::Response, BoxError>("the mempool only reads the state".into())
            })),
            1,
        ),
        BoxCloneService::new(state_at(latest_chain_tip.clone())),
        Buffer::new(BoxService::new(verifier_with_only_this_rule(&network)), 1),
        sync_status,
        latest_chain_tip,
        chain_tip_change,
        test_misbehavior::reporter(),
        Vec::new(),
        zn::UnconditionalPeers::default(),
    );

    // The mempool stops if nobody listens to its changes.
    let _listener = changes.subscribe();

    // The transaction can be in the last block before activation.
    let below = Height(ACTIVATION.0 - 2);
    chain.set_best_non_finalized_tip(tip_on_a_new_branch(below, 1));
    mempool.enable(&mut recent_syncs).await;
    submit(&mut mempool, &orchard_tx).await;
    assert!(mempool.storage().contains_transaction_exact(&id.mined_id()));

    // The other branch is already past the activation height.
    chain.set_best_non_finalized_tip(tip_on_a_new_branch(ACTIVATION, 2));
    finish_verification(&mut mempool).await;
    assert_eq!(mempool.storage().transaction_count(), 0);
    assert!(mempool.storage().contains_rejected(&id));

    // Back on a branch below activation, the transaction is valid again.
    chain.set_best_non_finalized_tip(tip_on_a_new_branch(below, 3));
    finish_verification(&mut mempool).await;
    assert!(!mempool.storage().contains_rejected(&id));
    submit(&mut mempool, &orchard_tx).await;
    assert!(mempool.storage().contains_transaction_exact(&id.mined_id()));
}

/// Returns a tip whose parent is no other block of this test.
fn tip_on_a_new_branch(height: Height, branch: u8) -> ChainTipBlock {
    ChainTipBlock {
        hash: block::Hash([branch; 32]),
        height,
        time: Utc::now(),
        transactions: Vec::new(),
        transaction_hashes: Arc::from([]),
        previous_block_hash: block::Hash([branch + 100; 32]),
    }
}

/// A state with the tip of `chain`, and none of the transactions that the mempool looks up.
fn state_at(
    chain: LatestChainTip,
) -> impl tower::Service<
    zs::ReadRequest,
    Response = zs::ReadResponse,
    Error = BoxError,
    Future = impl Send + 'static,
> + Clone
       + Send
       + 'static {
    service_fn(move |request| {
        let tip = chain.best_tip_height_and_hash();
        async move {
            match request {
                zs::ReadRequest::Tip => Ok(zs::ReadResponse::Tip(tip)),
                zs::ReadRequest::Transaction(_) => Ok(zs::ReadResponse::Transaction(None)),
                request => Err(format!("unexpected request: {request:?}").into()),
            }
        }
    })
}

/// A transaction verifier that only applies the rule under test, at the height that the mempool asks
/// for.
fn verifier_with_only_this_rule(
    network: &Network,
) -> impl tower::Service<
    tx::Request,
    Response = tx::Response,
    Error = zakura_consensus::error::TransactionError,
    Future = impl Send + 'static,
> + Send
       + 'static {
    let network = network.clone();
    service_fn(move |request: tx::Request| {
        let transaction = request
            .mempool_transaction()
            .expect("the mempool verifies mempool transactions");
        let result = check::no_orchard_actions_after_recovery_activation(
            transaction.transaction(),
            request.height(),
            &network,
        );
        async move {
            result?;
            Ok(tx::Response::from(
                VerifiedUnminedTx::new(
                    transaction,
                    Amount::try_from(1_000_000).expect("the fee is valid"),
                    0,
                    0,
                    Arc::new(Vec::new()),
                )
                .expect("the fee is high enough"),
            ))
        }
    })
}

/// Submits `transaction` to the mempool and waits until it was verified.
async fn submit(mempool: &mut Mempool, transaction: &UnminedTx) {
    let response = mempool
        .oneshot(Request::Queue(vec![transaction.clone().into()]))
        .await
        .expect("the mempool answers");
    let Response::Queued(queued) = response else {
        panic!("a queue request has a queue response");
    };
    assert!(queued.iter().all(Result::is_ok), "{queued:?}");
    finish_verification(mempool).await;
}

/// Lets the mempool see the current tip, and waits until it has verified everything.
async fn finish_verification(mempool: &mut Mempool) {
    let finished = mempool.verification_finished();
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            mempool.dummy_call().await;
            if mempool.tx_downloads().in_flight() == 0 {
                break;
            }
            finished.notified().await;
        }
    })
    .await
    .expect("every verification ends");
}

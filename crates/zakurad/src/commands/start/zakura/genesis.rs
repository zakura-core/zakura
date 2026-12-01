//! Commits genesis that native peers serve, on a node whose state lacks it.

use std::time::Duration;

use eyre::{eyre, Report};
use futures::FutureExt;
use tower::{Service, ServiceExt};
use tracing::{info, warn};

use zakura_chain::block;
use zakura_network::zakura::GenesisFetch;

use super::ZAKURA_BLOCK_SYNC_DRIVER_TIMEOUT;

/// How long one fetch round waits for a native peer to serve genesis. A round
/// without genesis logs and starts another, which asks every connected peer
/// again: a peer that lacked genesis in one round may hold it in the next.
const GENESIS_FETCH_ROUND: Duration = Duration::from_secs(30);

/// How long verifying and committing the fetched genesis may take. A checkpoint
/// commit of one block finishes well within this on a slow disk.
const GENESIS_COMMIT_TIMEOUT: Duration = Duration::from_secs(60);

/// How long to wait after a fetched genesis fails to commit before fetching it
/// again, so a local verifier fault does not loop genesis downloads.
const GENESIS_REFETCH_DELAY: Duration = Duration::from_secs(5);

/// Fetch genesis from native peers through `fetch` and commit it through
/// `verifier`, until `read_state` holds genesis.
///
/// The block-sync peer routines already matched the block's header hash to
/// [`GenesisFetch::genesis_hash`]. This function checks the hash again before
/// it trusts the block. A block that fails verification is fetched again after
/// [`GENESIS_REFETCH_DELAY`]. Returning drops `fetch`, which ends it for the
/// peer routines.
pub(crate) async fn commit_native_genesis<Verifier, ReadState>(
    mut fetch: GenesisFetch,
    verifier: Verifier,
    read_state: ReadState,
) -> Result<(), Report>
where
    Verifier: Service<
            zakura_consensus::Request,
            Response = block::Hash,
            Error = zakura_consensus::BoxError,
        > + Clone
        + Send
        + 'static,
    Verifier::Future: Send,
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + 'static,
    ReadState::Future: Send,
{
    let genesis_hash = fetch.genesis_hash();
    while !state_contains(read_state.clone(), genesis_hash).await? {
        info!(
            ?genesis_hash,
            "requesting the genesis block from native peers"
        );
        let Ok(delivered) = tokio::time::timeout(GENESIS_FETCH_ROUND, fetch.fetch().boxed()).await
        else {
            info!(
                ?genesis_hash,
                "still waiting for a native peer to serve the genesis block, asking peers again"
            );
            fetch.ask_again();
            continue;
        };
        if delivered.block().hash() != genesis_hash {
            warn!(
                fetched = ?delivered.block().hash(),
                ?genesis_hash,
                "native genesis fetch returned another block, disconnecting supplier and fetching again"
            );
            delivered.reject_tampered();
            continue;
        }
        let block = delivered.block().clone();
        let commit = verifier
            .clone()
            .oneshot(zakura_consensus::Request::Commit(block.into()));
        match tokio::time::timeout(GENESIS_COMMIT_TIMEOUT, commit).await {
            Ok(Ok(hash)) => {
                info!(?hash, "committed the genesis block from a native peer");
                continue;
            }
            Ok(Err(error)) => {
                use zakura_header_chain::BodyVerificationClass;

                match super::block_verify_error_class(&error) {
                    BodyVerificationClass::Duplicate => continue,
                    BodyVerificationClass::PayloadMismatch(kind) if kind.proves_tampered_body() => {
                        warn!(
                            ?error,
                            "a native peer served a tampered genesis body, disconnecting supplier"
                        );
                        delivered.reject_tampered();
                        continue;
                    }
                    BodyVerificationClass::ConsensusInvalid(_) => {
                        warn!(
                            ?error,
                            "a native peer served a consensus-invalid genesis body, disconnecting supplier"
                        );
                        delivered.reject_tampered();
                        continue;
                    }
                    BodyVerificationClass::PayloadMismatch(_)
                    | BodyVerificationClass::Retryable(_) => warn!(
                        ?error,
                        "the genesis block from a native peer did not commit, fetching it again"
                    ),
                }
            }
            Err(_) => warn!(
                timeout = ?GENESIS_COMMIT_TIMEOUT,
                "committing the genesis block from a native peer timed out, fetching it again"
            ),
        }
        tokio::time::sleep(GENESIS_REFETCH_DELAY).await;
    }
    Ok(())
}

/// Whether the best chain in `read_state` contains `hash`.
pub(crate) async fn state_contains<ReadState>(
    read_state: ReadState,
    hash: block::Hash,
) -> Result<bool, Report>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Send,
    ReadState::Future: Send,
{
    let depth = read_state.oneshot(zakura_state::ReadRequest::Depth(hash));
    match tokio::time::timeout(ZAKURA_BLOCK_SYNC_DRIVER_TIMEOUT, depth)
        .await
        .map_err(|_| eyre!("timed out reading whether state holds genesis"))?
        .map_err(|error| eyre!(error))?
    {
        zakura_state::ReadResponse::Depth(depth) => Ok(depth.is_some()),
        response => Err(eyre!("unexpected Depth response: {response:?}")),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tower::service_fn;
    use zakura_chain::{block::genesis::regtest_genesis_block, parameters::Network};

    use super::*;

    /// A state that holds genesis once the recorded commits include it.
    fn read_state(
        committed: Arc<Mutex<Vec<block::Hash>>>,
    ) -> impl Service<
        zakura_state::ReadRequest,
        Response = zakura_state::ReadResponse,
        Error = zakura_state::BoxError,
        Future = impl Send,
    > + Clone
           + Send
           + 'static {
        service_fn(move |request| {
            let committed = committed.clone();
            async move {
                let zakura_state::ReadRequest::Depth(hash) = request else {
                    unreachable!("the genesis commit reads only Depth");
                };
                let held = committed
                    .lock()
                    .expect("lock is not poisoned")
                    .contains(&hash);
                Ok(zakura_state::ReadResponse::Depth(held.then_some(0)))
            }
        })
    }

    /// A verifier that fails the first `failures` commits, then records each
    /// committed hash in `committed`. Returns the attempt counter too.
    fn verifier(
        failures: usize,
        committed: Arc<Mutex<Vec<block::Hash>>>,
    ) -> (
        impl Service<
                zakura_consensus::Request,
                Response = block::Hash,
                Error = zakura_consensus::BoxError,
                Future = impl Send,
            > + Clone
            + Send
            + 'static,
        Arc<Mutex<usize>>,
    ) {
        let attempts = Arc::new(Mutex::new(0));
        let service = service_fn({
            let attempts = attempts.clone();
            move |request| {
                let committed = committed.clone();
                let attempts = attempts.clone();
                async move {
                    let zakura_consensus::Request::Commit(block) = request else {
                        unreachable!("the genesis commit sends only Commit");
                    };
                    let mut attempts = attempts.lock().expect("lock is not poisoned");
                    *attempts += 1;
                    if *attempts <= failures {
                        return Err::<block::Hash, zakura_consensus::BoxError>(
                            "verifier fault".into(),
                        );
                    }
                    committed
                        .lock()
                        .expect("lock is not poisoned")
                        .push(block.hash());
                    Ok(block.hash())
                }
            }
        });
        (service, attempts)
    }

    /// Let spawned tasks run without letting paused time auto-advance.
    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn the_fetched_genesis_is_committed_once() {
        let network = Network::new_regtest(Default::default());
        let genesis = regtest_genesis_block();
        assert_eq!(genesis.hash(), network.genesis_hash());
        let fetch = GenesisFetch::for_network(&network);
        let peer = fetch.handle();
        let committed = Arc::new(Mutex::new(Vec::new()));
        let (verifier, _) = verifier(0, committed.clone());

        let committing = tokio::spawn(commit_native_genesis(
            fetch,
            verifier,
            read_state(committed.clone()),
        ));
        assert!(peer.serve_as_peer(genesis.clone()));
        tokio::time::timeout(Duration::from_secs(5), committing)
            .await
            .expect("the commit finishes")
            .expect("the task does not panic")
            .expect("the commit succeeds");

        assert_eq!(*committed.lock().unwrap(), vec![genesis.hash()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_commit_waits_before_fetching_again() {
        let network = Network::new_regtest(Default::default());
        let genesis = regtest_genesis_block();
        let fetch = GenesisFetch::for_network(&network);
        let peer = fetch.handle();
        let committed = Arc::new(Mutex::new(Vec::new()));
        let (verifier, attempts) = verifier(1, committed.clone());

        let committing = tokio::spawn(commit_native_genesis(
            fetch,
            verifier,
            read_state(committed.clone()),
        ));
        assert!(peer.serve_as_peer(genesis.clone()));
        settle().await;
        assert_eq!(*attempts.lock().unwrap(), 1, "the first commit failed");
        assert!(
            !peer.serve_as_peer(genesis.clone()),
            "the fetch stays disarmed right after a failed commit"
        );

        tokio::time::advance(GENESIS_REFETCH_DELAY - Duration::from_millis(1)).await;
        settle().await;
        assert!(
            !peer.serve_as_peer(genesis.clone()),
            "no new round before the refetch delay"
        );

        tokio::time::advance(Duration::from_millis(1)).await;
        settle().await;
        assert!(
            peer.serve_as_peer(genesis.clone()),
            "a new round arms after the refetch delay"
        );
        tokio::time::timeout(Duration::from_secs(5), committing)
            .await
            .expect("the commit finishes")
            .expect("the task does not panic")
            .expect("the commit succeeds");
        assert_eq!(*attempts.lock().unwrap(), 2);
        assert_eq!(*committed.lock().unwrap(), vec![genesis.hash()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_tampered_genesis_rejection_refetches_immediately_without_refetch_delay() {
        let network = Network::new_regtest(Default::default());
        let genesis = regtest_genesis_block();
        let fetch = GenesisFetch::for_network(&network);
        let peer = fetch.handle();
        let committed = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(Mutex::new(0usize));
        let verifier = service_fn({
            let committed = committed.clone();
            let attempts = attempts.clone();
            move |request| {
                let committed = committed.clone();
                let attempts = attempts.clone();
                async move {
                    let zakura_consensus::Request::Commit(block) = request else {
                        unreachable!("the genesis commit sends only Commit");
                    };
                    let mut attempts = attempts.lock().expect("lock is not poisoned");
                    *attempts += 1;
                    if *attempts == 1 {
                        return Err::<block::Hash, zakura_consensus::BoxError>(
                            zakura_consensus::VerifyBlockError::Block {
                                source: zakura_consensus::BlockError::BadMerkleRoot {
                                    actual: zakura_chain::block::merkle::Root([0; 32]),
                                    expected: zakura_chain::block::merkle::Root([1; 32]),
                                },
                            }
                            .into(),
                        );
                    }
                    committed
                        .lock()
                        .expect("lock is not poisoned")
                        .push(block.hash());
                    Ok(block.hash())
                }
            }
        });

        let committing = tokio::spawn(commit_native_genesis(
            fetch,
            verifier,
            read_state(committed.clone()),
        ));
        assert!(peer.serve_as_peer(genesis.clone()));
        settle().await;
        assert_eq!(*attempts.lock().unwrap(), 1);
        assert!(
            peer.serve_as_peer(genesis.clone()),
            "a tampered body rejection arms the next round immediately without waiting GENESIS_REFETCH_DELAY"
        );
        tokio::time::timeout(Duration::from_secs(5), committing)
            .await
            .expect("the commit finishes")
            .expect("the task does not panic")
            .expect("the commit succeeds");
        assert_eq!(*attempts.lock().unwrap(), 2);
        assert_eq!(*committed.lock().unwrap(), vec![genesis.hash()]);
    }
}

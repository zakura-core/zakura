//! Tests for Zcash transaction consensus checks.

#![allow(clippy::unwrap_in_result)]

//
// TODO: split fixed test vectors into a `vectors` module?

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use crate::primitives::batch_control::{Batch, BatchControl};
use crate::primitives::fallback::Fallback;
use chrono::{DateTime, TimeZone, Utc};
use eyre::Report;
use futures::{FutureExt, TryFutureExt};
use halo2::pasta::{group::ff::PrimeField, pallas};
use tokio::time::timeout;
use tower::{buffer::Buffer, service_fn, Service, ServiceExt};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::{self, Block, Height},
    orchard::{Action, AuthorizedAction, Flags},
    parameters::{
        testnet::{ConfiguredActivationHeights, Parameters},
        Network, NetworkUpgrade, GLOBAL_SHIELDED_BUDGET, ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
    },
    primitives::Groth16Proof,
    sapling,
    serialization::{
        AtLeastOne, DateTime32, ZcashDeserialize, ZcashDeserializeInto, ZcashSerialize,
    },
    sprout,
    transaction::{
        arbitrary::{
            fake_v6_with_orchard_and_ironwood_actions, insert_fake_orchard_shielded_data,
            test_transactions, transactions_from_blocks, v5_transactions,
        },
        zip317, Hash, HashType, JoinSplitData, LockTime, Transaction,
    },
    transparent::{self, CoinbaseSpendRestriction},
};
use zakura_chain::{ironwood, orchard};

#[cfg(feature = "sprout")]
use ed25519_zebra as ed25519;

use zakura_node_services::mempool;
use zakura_state::ValidateContextError;
use zakura_test::mock_service::{MockService, PanicAssertion};

use crate::{error::TransactionError, primitives, BoxError};

use super::{check, Request, Verifier};

#[cfg(test)]
mod prop;
mod v7;
mod zip219;

/// The post-quantum transparent output, once per signature scheme: the file is written
/// against `crypto` and `PARAMETERS`, so each scheme runs every case. One is defined.
mod pq {
    mod bonsai {
        use zcash_transparent::pq::bonsai as crypto;
        const PARAMETERS: zcash_transparent::pq::ParameterSet =
            zcash_transparent::pq::ParameterSet::Bonsai;
        include!("tests/pq.rs");
    }
}

#[tokio::test]
async fn cancelled_owned_transaction_verification_keeps_queued_script_charge() {
    use std::task::{Context, Waker};
    use zakura_node_services::block_memory::{Admission, DecodedBlockPool};

    let block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_434873_BYTES[..]).unwrap();
    let height = block.coinbase_height().unwrap();
    let time = block.header.time;
    let index = block
        .transactions
        .iter()
        .position(|tx| {
            matches!(
                tx.as_ref(),
                Transaction::V4 {
                    joinsplit_data: None,
                    sapling_shielded_data: None,
                    ..
                }
            ) && !tx.is_coinbase()
        })
        .expect("the block contains a transparent V4 spend");
    let bytes = block.attributed_memory_size_bytes();
    let pool = DecodedBlockPool::for_pipeline(std::num::NonZeroU64::MAX, bytes);
    let owner = pool.try_admit(block, Admission::WithinLimit).unwrap();
    let transaction = owner.transaction(index).unwrap();
    let known_utxos: HashMap<_, _> = transaction
        .spent_outpoints()
        .map(|outpoint| {
            (
                outpoint,
                transparent::OrderedUtxo {
                    utxo: transparent::Utxo {
                        output: transparent::Output {
                            value: 0.try_into().unwrap(),
                            lock_script: transparent::Script::new(&[]),
                        },
                        height: Height(1),
                        from_coinbase: false,
                        pq_lock: None,
                    },
                    tx_index_in_block: 0,
                },
            )
        })
        .collect();
    let known_outpoint_hashes = known_utxos.keys().map(|outpoint| outpoint.hash).collect();
    let mut verifier = Verifier::new_for_tests(
        &Network::Mainnet,
        service_fn(|_| async { panic!("all spent outputs are supplied by the request") }),
    );
    let mut future = verifier.call(Request::Block {
        transaction_id: transaction.unmined_id(),
        transaction,
        known_utxos: Arc::new(known_utxos),
        known_outpoint_hashes: Arc::new(known_outpoint_hashes),
        parent_utxos: Arc::new(HashMap::new()),
        height,
        time,
    });
    drop(owner);
    let workers = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()
        .unwrap();
    workers.install(|| {
        let result = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            result.is_pending(),
            "verification must queue script work: {result:?}"
        );
        drop(future);
        assert_eq!(
            pool.reserved_bytes(),
            bytes,
            "the transaction verifier must pass ownership to its queued script jobs"
        );
    });
    timeout(std::time::Duration::from_secs(5), async {
        loop {
            let available = pool.capacity().notified();
            tokio::pin!(available);
            available.as_mut().enable();
            if pool.reserved_bytes() == 0 {
                break;
            }
            available.await;
        }
    })
    .await
    .expect("queued script workers release their ownership");
}

mod mempool_precheck;

/// Returns the timeout duration for tests, extended when running under coverage
/// instrumentation to account for the performance overhead.
fn test_timeout() -> std::time::Duration {
    // Check if we're running under cargo-llvm-cov by looking for its environment variables
    if std::env::var("LLVM_COV_FLAGS").is_ok() || std::env::var("CARGO_LLVM_COV").is_ok() {
        // Use a 5x longer timeout when running with coverage (150 seconds)
        std::time::Duration::from_secs(150)
    } else {
        std::time::Duration::from_secs(30)
    }
}

fn block_lookup_fixture(
    input_count: u32,
    known_every: u32,
) -> (Request, HashMap<transparent::OutPoint, transparent::Utxo>) {
    block_lookup_fixture_from(input_count, known_every, 0)
}

fn block_lookup_fixture_from(
    input_count: u32,
    known_every: u32,
    first_input: u32,
) -> (Request, HashMap<transparent::OutPoint, transparent::Utxo>) {
    let mut inputs = Vec::new();
    let mut known_utxos = HashMap::new();
    let mut expected = HashMap::new();
    for index in first_input..first_input + input_count {
        let (input, _, utxos) = mock_transparent_transfer(
            Height(1),
            true,
            index,
            Amount::try_from(u64::from(index) + 1).unwrap(),
        );
        inputs.push(input);
        for (outpoint, utxo) in utxos {
            expected.insert(outpoint, utxo.utxo.clone());
            if known_every != 0 && index % known_every == 0 {
                known_utxos.insert(outpoint, utxo);
            }
        }
    }
    let transaction = Arc::new(Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs,
        outputs: Vec::new(),
        lock_time: LockTime::unlocked(),
        expiry_height: Height(2),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    });
    let request = Request::Block {
        transaction_id: transaction.unmined_id(),
        transaction: transaction.into(),
        known_outpoint_hashes: Arc::new(HashSet::new()),
        known_utxos: Arc::new(known_utxos),
        parent_utxos: Arc::new(HashMap::new()),
        height: Height(2),
        time: Utc::now(),
    };
    (request, expected)
}

#[tokio::test]
async fn block_utxo_lookups_are_bounded_and_preserve_input_order() {
    for input_count in [0, 1, 2, 63, 64, 65, 129] {
        for known_every in [0, 1, 3] {
            let (request, expected) = block_lookup_fixture(input_count, known_every);
            let Request::Block { transaction, .. } = &request else {
                unreachable!()
            };
            let expected_outputs: Vec<_> = transaction
                .inputs()
                .iter()
                .map(|input| expected[&input.outpoint().unwrap()].output.clone())
                .collect();
            let sighash = |outputs| {
                zakura_chain::transaction::SigHasher::new(
                    transaction,
                    NetworkUpgrade::Nu5,
                    Arc::new(outputs),
                    &[],
                )
                .unwrap()
                .sighash(HashType::ALL, None)
            };
            let expected_sighash = sighash(expected_outputs.clone());
            if input_count > 1 {
                let mut reversed = expected_outputs.clone();
                reversed.reverse();
                assert_ne!(sighash(reversed), expected_sighash);
            }
            let transaction = transaction.clone();
            let mut remaining = expected.len() - request.known_utxos().len();
            let (requests, mut received) = tokio::sync::mpsc::unbounded_channel();
            let state = service_fn(move |request| {
                let zakura_state::Request::AwaitUtxo(outpoint) = request else {
                    panic!("block lookups must use AwaitUtxo")
                };
                let (respond, response) = tokio::sync::oneshot::channel();
                requests.send((outpoint, respond)).unwrap();
                async move { response.await.unwrap() }
            });
            let lookup = Verifier::<
                _,
                tower::util::BoxCloneService<mempool::Request, mempool::Response, BoxError>,
            >::spent_utxos(
                transaction.clone(),
                request,
                tower::timeout::Timeout::new(state, super::UTXO_LOOKUP_TIMEOUT),
                None,
            );
            futures::pin_mut!(lookup);

            while remaining > 0 {
                tokio::task::yield_now().await;
                assert!(futures::poll!(&mut lookup).is_pending());
                let mut batch = Vec::new();
                while let Ok(pending) = received.try_recv() {
                    batch.push(pending);
                }
                // No response is available until the entire window has started.
                assert_eq!(
                    batch.len(),
                    remaining.min(64),
                    "inputs={input_count}, known_every={known_every}, remaining={remaining}"
                );
                remaining -= batch.len();
                for (outpoint, respond) in batch.into_iter().rev() {
                    respond
                        .send(Ok(zakura_state::Response::Utxo(
                            expected[&outpoint].clone(),
                        )))
                        .unwrap();
                }
            }

            let (utxos, outputs, _pq_outputs, mempool_outpoints) =
                timeout(test_timeout(), lookup).await.unwrap().unwrap();
            assert_eq!(utxos, expected);
            assert_eq!(outputs, expected_outputs);
            assert_eq!(
                zakura_chain::transaction::SigHasher::new(
                    &transaction,
                    NetworkUpgrade::Nu5,
                    Arc::new(outputs),
                    &[],
                )
                .unwrap()
                .sighash(HashType::ALL, None),
                expected_sighash,
            );
            assert!(mempool_outpoints.is_empty());
            assert!(received.try_recv().is_err());
        }
    }
}

#[tokio::test]
async fn block_utxo_lookups_wait_for_readiness_once_per_transaction() {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Poll},
    };

    #[derive(Clone)]
    struct PendingState(Arc<AtomicUsize>);

    impl Service<zakura_state::Request> for PendingState {
        type Response = zakura_state::Response;
        type Error = BoxError;
        type Future = futures::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Poll::Pending
        }

        fn call(&mut self, _: zakura_state::Request) -> Self::Future {
            panic!("state has not admitted a request")
        }
    }

    for transaction_count in [1, 4, 16] {
        let polls = Arc::new(AtomicUsize::new(0));
        let mut lookups = Vec::new();
        for index in 0..transaction_count {
            let (request, _) = block_lookup_fixture_from(129, 0, index * 129);
            let Request::Block { transaction, .. } = &request else {
                unreachable!()
            };
            lookups.push(Box::pin(Verifier::<
                _,
                tower::util::BoxCloneService<mempool::Request, mempool::Response, BoxError>,
            >::spent_utxos(
                transaction.clone(),
                request,
                tower::timeout::Timeout::new(
                    PendingState(polls.clone()),
                    super::UTXO_LOOKUP_TIMEOUT,
                ),
                None,
            )));
        }
        for lookup in &mut lookups {
            assert!(futures::poll!(lookup).is_pending());
        }
        assert_eq!(
            polls.load(Ordering::Relaxed),
            usize::try_from(transaction_count).unwrap()
        );
    }
}

#[tokio::test]
async fn block_utxo_aggregate_windows_are_independent_and_cancel_together() {
    for transaction_count in [2, 8, 16] {
        let (requests, mut received) = tokio::sync::mpsc::unbounded_channel();
        let state = service_fn(move |request| {
            let zakura_state::Request::AwaitUtxo(outpoint) = request else {
                panic!("block lookups use AwaitUtxo")
            };
            let (respond, response) = tokio::sync::oneshot::channel();
            requests.send((outpoint, respond)).unwrap();
            async move { response.await.unwrap() }
        });
        let mut lookups = Vec::new();
        let mut expected = HashMap::new();
        for index in 0..transaction_count {
            let (request, utxos) = block_lookup_fixture_from(1001, 0, index * 1001);
            expected.extend(utxos);
            let Request::Block { transaction, .. } = &request else {
                unreachable!()
            };
            lookups.push(Box::pin(Verifier::<
                _,
                tower::util::BoxCloneService<mempool::Request, mempool::Response, BoxError>,
            >::spent_utxos(
                transaction.clone(),
                request,
                tower::timeout::Timeout::new(state.clone(), super::UTXO_LOOKUP_TIMEOUT),
                None,
            )));
        }
        for lookup in &mut lookups {
            assert!(futures::poll!(lookup).is_pending());
        }
        let mut pending = Vec::new();
        while let Ok(request) = received.try_recv() {
            pending.push(request);
        }
        // The bound multiplies across transactions; it is not a shared limit.
        assert_eq!(
            pending.len(),
            usize::try_from(transaction_count).unwrap() * 64
        );

        // One completion admits one replacement while every other request waits.
        let (outpoint, respond) = pending.pop().unwrap();
        respond
            .send(Ok(zakura_state::Response::Utxo(
                expected[&outpoint].clone(),
            )))
            .unwrap();
        for lookup in &mut lookups {
            assert!(futures::poll!(lookup).is_pending());
        }
        pending.push(received.try_recv().unwrap());
        assert!(received.try_recv().is_err());

        // A failed transaction cancels its own window without cancelling its peers.
        let (_, respond) = pending.remove(0);
        respond
            .send(Err(std::io::Error::other("injected state error").into()))
            .unwrap();
        assert!(matches!(
            futures::poll!(&mut lookups[0]),
            std::task::Poll::Ready(Err(_))
        ));
        for lookup in &mut lookups[1..] {
            assert!(futures::poll!(lookup).is_pending());
        }
        assert_eq!(
            pending
                .iter()
                .filter(|(_, respond)| respond.is_closed())
                .count(),
            63
        );

        drop(lookups);
        assert!(pending.iter().all(|(_, respond)| respond.is_closed()));
    }
}

#[tokio::test(start_paused = true)]
async fn block_utxo_lookup_failure_cancels_pending_requests() {
    for input_count in [1, 65] {
        for expire in [false, true] {
            let (request, _) = block_lookup_fixture(input_count, 0);
            let Request::Block { transaction, .. } = &request else {
                unreachable!()
            };
            let (requests, mut received) = tokio::sync::mpsc::unbounded_channel();
            let state = service_fn(move |_| {
                let (respond, response) = tokio::sync::oneshot::channel();
                requests.send(respond).unwrap();
                async move { response.await.unwrap() }
            });
            let lookup = Verifier::<
                _,
                tower::util::BoxCloneService<mempool::Request, mempool::Response, BoxError>,
            >::spent_utxos(
                transaction.clone(),
                request,
                tower::timeout::Timeout::new(state, super::UTXO_LOOKUP_TIMEOUT),
                None,
            );
            futures::pin_mut!(lookup);
            assert!(futures::poll!(&mut lookup).is_pending());
            let mut pending = Vec::new();
            while let Ok(respond) = received.try_recv() {
                pending.push(respond);
            }
            assert_eq!(pending.len(), usize::try_from(input_count).unwrap().min(64));
            if expire {
                tokio::time::advance(super::UTXO_LOOKUP_TIMEOUT).await;
            } else {
                pending
                    .pop()
                    .unwrap()
                    .send(Err("lookup failed".into()))
                    .unwrap();
            }
            let error = lookup.await.unwrap_err();
            if expire {
                assert!(matches!(error, TransactionError::TransparentInputNotFound));
            } else {
                assert!(error.to_string().contains("lookup failed"), "{error}");
            }
            assert!(pending.iter().all(tokio::sync::oneshot::Sender::is_closed));
            assert!(received.try_recv().is_err());
        }
    }
}

#[tokio::test]
async fn block_utxo_lookup_refills_window_and_cancels_on_drop() {
    let (request, expected) = block_lookup_fixture(129, 0);
    let (requests, mut received) = tokio::sync::mpsc::unbounded_channel();
    let state = service_fn(move |request| {
        let zakura_state::Request::AwaitUtxo(outpoint) = request else {
            panic!("block lookups must use AwaitUtxo")
        };
        let (respond, response) = tokio::sync::oneshot::channel();
        requests.send((outpoint, respond)).unwrap();
        async move { response.await.unwrap() }
    });
    let mut lookup = Box::pin(Verifier::<
        _,
        tower::util::BoxCloneService<mempool::Request, mempool::Response, BoxError>,
    >::spent_utxos(
        request.transaction(),
        request,
        tower::timeout::Timeout::new(state, super::UTXO_LOOKUP_TIMEOUT),
        None,
    ));
    assert!(futures::poll!(&mut lookup).is_pending());
    let mut pending = Vec::new();
    while let Ok(request) = received.try_recv() {
        pending.push(request);
    }
    assert_eq!(pending.len(), 64);

    // Keep the first 63 requests blocked while completing each new tail request.
    for _ in 0..65 {
        let (outpoint, respond) = pending.pop().unwrap();
        respond
            .send(Ok(zakura_state::Response::Utxo(
                expected[&outpoint].clone(),
            )))
            .unwrap();
        tokio::task::yield_now().await;
        assert!(futures::poll!(&mut lookup).is_pending());
        pending.push(
            received
                .try_recv()
                .expect("one completed lookup must free one slot"),
        );
        assert!(
            received.try_recv().is_err(),
            "the window must remain bounded"
        );
    }

    drop(lookup);
    assert!(pending.iter().all(|(_, respond)| respond.is_closed()));
}

#[tokio::test]
async fn mempool_utxo_lookups_remain_serial_and_preserve_input_order() {
    let (block_request, expected) = block_lookup_fixture(4, 0);
    let transaction = block_request.transaction();
    let super::TransactionHandle::Shared(mempool_transaction) = &transaction else {
        panic!("the fixture supplies a shared transaction");
    };
    let outpoints: Vec<_> = transaction
        .inputs()
        .iter()
        .map(|input| input.outpoint().unwrap())
        .collect();
    let expected_outputs: Vec<_> = outpoints
        .iter()
        .map(|outpoint| expected[outpoint].output.clone())
        .collect();
    let (state_requests, mut state_received) = tokio::sync::mpsc::unbounded_channel();
    let state = service_fn(move |request| {
        let zakura_state::Request::UnspentBestChainUtxo(outpoint) = request else {
            panic!("mempool lookups must use UnspentBestChainUtxo")
        };
        let (respond, response) = tokio::sync::oneshot::channel();
        state_requests.send((outpoint, respond)).unwrap();
        async move { response.await.unwrap() }
    });
    let (mempool_requests, mut mempool_received) = tokio::sync::mpsc::unbounded_channel();
    let mempool = service_fn(move |request| {
        let mempool::Request::AwaitOutput(outpoint) = request else {
            panic!("missing chain outputs must use AwaitOutput")
        };
        let (respond, response) = tokio::sync::oneshot::channel();
        mempool_requests.send((outpoint, respond)).unwrap();
        async move { response.await.unwrap() }
    });
    let request = Request::Mempool {
        transaction: mempool_transaction.clone().into(),
        height: Height(2),
    };
    let lookup = Verifier::spent_utxos(
        transaction,
        request,
        tower::timeout::Timeout::new(state, super::UTXO_LOOKUP_TIMEOUT),
        Some(tower::timeout::Timeout::new(
            mempool,
            super::MEMPOOL_OUTPUT_LOOKUP_TIMEOUT,
        )),
    );
    futures::pin_mut!(lookup);
    for (index, expected_outpoint) in outpoints.iter().enumerate() {
        assert!(futures::poll!(&mut lookup).is_pending());
        let (outpoint, respond) = state_received.try_recv().unwrap();
        assert_eq!(outpoint, *expected_outpoint);
        assert!(state_received.try_recv().is_err());
        assert!(mempool_received.try_recv().is_err());
        let utxo = (index % 2 == 1).then(|| expected[&outpoint].clone());
        respond
            .send(Ok::<_, BoxError>(
                zakura_state::Response::UnspentBestChainUtxo(utxo),
            ))
            .unwrap();
    }
    for index in [0, 2] {
        assert!(futures::poll!(&mut lookup).is_pending());
        let (outpoint, respond) = mempool_received.try_recv().unwrap();
        assert_eq!(outpoint, outpoints[index]);
        assert!(mempool_received.try_recv().is_err());
        respond
            .send(Ok::<_, BoxError>(mempool::Response::UnspentOutput(
                transparent::CreatedOutput::Legacy(expected[&outpoint].output.clone()),
            )))
            .unwrap();
    }
    let (utxos, outputs, _pq_outputs, mempool_outpoints) =
        timeout(test_timeout(), lookup).await.unwrap().unwrap();
    assert_eq!(outputs, expected_outputs);
    assert_eq!(mempool_outpoints, vec![outpoints[0], outpoints[2]]);
    for index in [0, 2] {
        assert_eq!(
            utxos[&outpoints[index]],
            transparent::Utxo::new(expected_outputs[index].clone(), Height(2), false)
        );
    }
    for index in [1, 3] {
        assert_eq!(utxos[&outpoints[index]], expected[&outpoints[index]]);
    }
}

#[tokio::test]
#[ignore = "manual lookup timing comparison; run with --ignored --nocapture"]
#[allow(clippy::print_stdout)]
async fn block_utxo_lookup_timing() {
    for (input_count, known_every, delayed, iterations) in [
        (0, 0, false, 100_000),
        (1, 1, false, 100_000),
        (1, 0, false, 100_000),
        (4, 0, false, 100_000),
        (64, 0, false, 1000),
        (1001, 1, false, 1000),
        (1001, 0, false, 1000),
        (1001, 0, true, 3),
    ] {
        let (request, expected) = block_lookup_fixture(input_count, known_every);
        let Request::Block { transaction, .. } = &request else {
            unreachable!()
        };
        let expected = Arc::new(expected);
        let state = service_fn(move |request| {
            let zakura_state::Request::AwaitUtxo(outpoint) = request else {
                panic!("block lookups must use AwaitUtxo")
            };
            let utxo = expected[&outpoint].clone();
            async move {
                if delayed {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                Ok::<_, BoxError>(zakura_state::Response::Utxo(utxo))
            }
        });
        let start = std::time::Instant::now();
        for _ in 0..iterations {
            let result = Verifier::<
                _,
                tower::util::BoxCloneService<mempool::Request, mempool::Response, BoxError>,
            >::spent_utxos(
                transaction.clone(),
                request.clone(),
                tower::timeout::Timeout::new(state.clone(), super::UTXO_LOOKUP_TIMEOUT),
                None,
            )
            .await
            .unwrap();
            std::hint::black_box(result);
        }
        println!(
            "inputs={input_count} known_every={known_every} delayed={delayed}: {:?}/transaction",
            start.elapsed() / iterations
        );
    }
}

#[test]
fn v5_transactions_basic_check() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    for network in Network::iter() {
        for transaction in v5_transactions(network.block_iter()) {
            match check::has_inputs_and_outputs(&transaction) {
                Ok(()) => (),
                Err(TransactionError::NoInputs) | Err(TransactionError::NoOutputs) => (),
                Err(_) => panic!("error must be NoInputs or NoOutputs"),
            };

            // make sure there are no joinsplits nor spends in coinbase
            check::coinbase_tx_no_prevout_joinsplit_spend(&transaction)?;
        }
    }

    Ok(())
}

#[test]
fn shielded_proof_sizes_are_enforced_for_in_memory_transactions() {
    let _init_guard = zakura_test::init();

    let shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");

    let make_v5 = |orchard_shielded_data| Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(orchard_shielded_data),
    };
    let make_v6 = |ironwood_shielded_data| Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_shielded_data),
    };

    assert_eq!(
        check::shielded_proof_size_is_canonical(&make_v5(Box::new(shielded_data.clone()))),
        Ok(())
    );
    assert_eq!(
        check::shielded_proof_size_is_canonical(&make_v6(shielded_data.clone())),
        Ok(())
    );

    let mut short = shielded_data.clone();
    short
        .proof
        .0
        .pop()
        .expect("real Orchard proof is not empty");
    let mut padded = shielded_data;
    padded.proof.0.push(0);

    for noncanonical in [short, padded] {
        assert_eq!(
            check::shielded_proof_size_is_canonical(&make_v5(Box::new(noncanonical.clone()))),
            Err(TransactionError::OrchardProofSize)
        );
        assert_eq!(
            check::shielded_proof_size_is_canonical(&make_v6(noncanonical)),
            Err(TransactionError::IronwoodProofSize)
        );
    }
}

/// Orchard and Ironwood nullifiers are separate namespaces: a V6 transaction
/// whose Orchard and Ironwood bundles happen to contain bit-identical
/// nullifiers must not be rejected as a double-spend, because each pool tracks
/// its own nullifier set. `spend_conflicts` must only reject duplicates
/// *within* a pool.
#[test]
fn matching_orchard_and_ironwood_nullifiers_are_not_conflicts() {
    let _init_guard = zakura_test::init();

    let shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");
    let transaction = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(shielded_data.clone())),
        ironwood_shielded_data: Some(shielded_data),
    };

    assert_eq!(
        transaction.orchard_nullifiers().collect::<Vec<_>>(),
        transaction.ironwood_nullifiers().collect::<Vec<_>>()
    );
    check::spend_conflicts(&transaction)
        .expect("matching bit patterns in separate nullifier sets are not duplicates");
}

#[test]
fn v5_transaction_with_orchard_actions_has_inputs_and_outputs() {
    for net in Network::iter() {
        let mut tx = v5_transactions(net.block_iter())
            .find(|transaction| {
                transaction.inputs().is_empty()
                    && transaction.outputs().is_empty()
                    && transaction.sapling_spends_per_anchor().next().is_none()
                    && transaction.sapling_outputs().next().is_none()
                    && transaction.joinsplit_count() == 0
            })
            .expect("V5 tx with only Orchard shielded data");

        tx.orchard_shielded_data_mut().unwrap().flags = Flags::empty();

        // The check will fail if the transaction has no flags
        assert_eq!(
            check::has_inputs_and_outputs(&tx),
            Err(TransactionError::NoInputs)
        );

        // If we add ENABLE_SPENDS flag it will pass the inputs check but fails with the outputs
        tx.orchard_shielded_data_mut().unwrap().flags = Flags::ENABLE_SPENDS;

        assert_eq!(
            check::has_inputs_and_outputs(&tx),
            Err(TransactionError::NoOutputs)
        );

        // If we add ENABLE_OUTPUTS flag it will pass the outputs check but fails with the inputs
        tx.orchard_shielded_data_mut().unwrap().flags = Flags::ENABLE_OUTPUTS;

        assert_eq!(
            check::has_inputs_and_outputs(&tx),
            Err(TransactionError::NoInputs)
        );

        // Finally make it valid by adding both required flags
        tx.orchard_shielded_data_mut().unwrap().flags =
            Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS;

        assert!(check::has_inputs_and_outputs(&tx).is_ok());
    }
}

fn nu6_3_test_network_and_height() -> (Network, Height) {
    let network = Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu6_3: Some(1),
            ..Default::default()
        })
        .expect("failed to set NU6.3 activation height")
        .clear_funding_streams()
        .to_network()
        .expect("failed to build configured network");

    (network, Height(1))
}

fn orchard_fixture() -> orchard::ShieldedData {
    let default_testnet = Network::new_default_testnet();

    v5_transactions(default_testnet.block_iter())
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include a transaction with Orchard shielded data")
}

fn orchard_shielded_data(value_balance: i64, flags: Flags) -> orchard::ShieldedData {
    let mut shielded_data = orchard_fixture();
    shielded_data.value_balance =
        Amount::<NegativeAllowed>::try_from(value_balance).expect("valid test amount");
    shielded_data.flags = flags;

    shielded_data
}

fn ironwood_shielded_data(value_balance: i64, flags: ironwood::Flags) -> ironwood::ShieldedData {
    let mut shielded_data = orchard_fixture();
    shielded_data.value_balance =
        Amount::<NegativeAllowed>::try_from(value_balance).expect("valid test amount");
    shielded_data.flags = flags;

    shielded_data
}

fn v6_pool_flow_transaction(
    orchard_shielded_data: Option<orchard::ShieldedData>,
    ironwood_shielded_data: Option<ironwood::ShieldedData>,
    transparent_outputs: Vec<transparent::Output>,
) -> Transaction {
    Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: Height(1),
        inputs: vec![],
        outputs: transparent_outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: orchard_shielded_data.map(Box::new),
        ironwood_shielded_data,
    }
}

fn transparent_output(value: u64) -> transparent::Output {
    transparent::Output {
        value: Amount::<NonNegative>::try_from(value).expect("valid test amount"),
        lock_script: transparent::Script::new(&[1, 1]),
    }
}

fn empty_utxos() -> HashMap<transparent::OutPoint, transparent::Utxo> {
    HashMap::new()
}

#[test]
fn orchard_rejects_net_deposits_after_nu6_3() {
    let (network, height) = nu6_3_test_network_and_height();

    let orchard_withdraw = v6_pool_flow_transaction(
        Some(orchard_shielded_data(10, Flags::ENABLE_SPENDS)),
        None,
        vec![transparent_output(10)],
    );

    assert_eq!(
        check::disabled_add_to_orchard_pool(&orchard_withdraw, height, &network),
        Ok(())
    );
    assert_eq!(check::has_inputs_and_outputs(&orchard_withdraw), Ok(()));
    assert_eq!(
        orchard_withdraw
            .value_balance(&empty_utxos())
            .expect("valid value balance")
            .remaining_transaction_value(),
        Ok(Amount::<NonNegative>::zero())
    );

    let orchard_no_flow = v6_pool_flow_transaction(
        Some(orchard_shielded_data(
            0,
            Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS,
        )),
        None,
        vec![],
    );

    // Zero value balance leaves the Orchard chain pool unchanged, so Orchard
    // spends and outputs in the same transaction remain valid after NU6.3.
    assert_eq!(
        check::disabled_add_to_orchard_pool(&orchard_no_flow, height, &network),
        Ok(())
    );

    let orchard_deposit = v6_pool_flow_transaction(
        Some(orchard_shielded_data(-10, Flags::ENABLE_OUTPUTS)),
        None,
        vec![],
    );

    assert_eq!(
        check::disabled_add_to_orchard_pool(&orchard_deposit, height, &network),
        Err(TransactionError::DisabledAddToOrchardPool)
    );
}

#[test]
fn coinbase_rejects_orchard_shielded_data_after_nu6_3() {
    let (network, height) = nu6_3_test_network_and_height();

    let coinbase_input = || transparent::Input::Coinbase {
        height,
        data: vec![],
        sequence: u32::MAX,
    };

    // A V6 coinbase carrying an Orchard bundle is rejected after NU6.3. The bundle has a
    // zero value balance, so `disabled_add_to_orchard_pool` does NOT catch it — this
    // structural rule is what rejects it (the two rules are not redundant).
    let coinbase_with_orchard = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::Height(Height(0)),
        expiry_height: height,
        inputs: vec![coinbase_input()],
        outputs: vec![],
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(orchard_shielded_data(0, Flags::ENABLE_OUTPUTS))),
        ironwood_shielded_data: None,
    };
    assert!(coinbase_with_orchard.is_coinbase());
    assert_eq!(
        check::coinbase_has_no_orchard_shielded_data(&coinbase_with_orchard, height, &network),
        Err(TransactionError::CoinbaseHasOrchardShieldedData)
    );
    assert_eq!(
        check::disabled_add_to_orchard_pool(&coinbase_with_orchard, height, &network),
        Ok(())
    );

    // A V6 coinbase paying shielded output through Ironwood (no Orchard bundle) is allowed.
    let coinbase_with_ironwood = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::Height(Height(0)),
        expiry_height: height,
        inputs: vec![coinbase_input()],
        outputs: vec![],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_shielded_data(0, ironwood::Flags::ENABLE_OUTPUTS)),
    };
    assert_eq!(
        check::coinbase_has_no_orchard_shielded_data(&coinbase_with_ironwood, height, &network),
        Ok(())
    );

    // Before NU6.3 the rule is a no-op: the same Orchard-bearing coinbase is allowed below
    // the NU6.3 activation height.
    assert_eq!(
        check::coinbase_has_no_orchard_shielded_data(&coinbase_with_orchard, Height(0), &network),
        Ok(())
    );
}

#[test]
fn orchard_cross_address_flag_is_disabled_after_nu6_3() {
    let orchard_cross_address = v6_pool_flow_transaction(
        Some(orchard_shielded_data(
            0,
            Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS | Flags::ENABLE_CROSS_ADDRESS,
        )),
        None,
        vec![],
    );

    assert_eq!(
        check::orchard_cross_address_disabled(&orchard_cross_address),
        Err(TransactionError::OrchardHasEnableCrossAddress)
    );

    let ironwood_cross_address = v6_pool_flow_transaction(
        None,
        Some(ironwood_shielded_data(
            0,
            ironwood::Flags::ENABLE_SPENDS
                | ironwood::Flags::ENABLE_OUTPUTS
                | ironwood::Flags::ENABLE_CROSS_ADDRESS,
        )),
        vec![],
    );

    assert_eq!(
        check::orchard_cross_address_disabled(&ironwood_cross_address),
        Ok(())
    );
}

#[test]
fn ironwood_cross_address_flag_is_optional_after_nu6_3() {
    // After NU6.3 the cross-address bit is OPTIONAL for Ironwood shielded data: a bundle
    // is accepted whether or not it sets ENABLE_CROSS_ADDRESS. (Orchard bundles still MUST
    // NOT set it — that rule is unrelated and lives in `orchard_cross_address_disabled`.)
    let ironwood_without_cross_address = v6_pool_flow_transaction(
        None,
        Some(ironwood_shielded_data(
            0,
            ironwood::Flags::ENABLE_SPENDS | ironwood::Flags::ENABLE_OUTPUTS,
        )),
        vec![],
    );

    // `has_enough_ironwood_flags` is the only consensus check that inspects Ironwood flags,
    // and it ignores the cross-address bit, so a bundle without it is accepted.
    assert_eq!(
        check::has_enough_ironwood_flags(&ironwood_without_cross_address),
        Ok(())
    );
    // The Orchard cross-address rule must stay a no-op on an Ironwood-only bundle.
    assert_eq!(
        check::orchard_cross_address_disabled(&ironwood_without_cross_address),
        Ok(())
    );

    let ironwood_with_cross_address = v6_pool_flow_transaction(
        None,
        Some(ironwood_shielded_data(
            0,
            ironwood::Flags::ENABLE_SPENDS
                | ironwood::Flags::ENABLE_OUTPUTS
                | ironwood::Flags::ENABLE_CROSS_ADDRESS,
        )),
        vec![],
    );

    assert_eq!(
        check::has_enough_ironwood_flags(&ironwood_with_cross_address),
        Ok(())
    );
    assert_eq!(
        check::orchard_cross_address_disabled(&ironwood_with_cross_address),
        Ok(())
    );
}

#[test]
fn ironwood_cross_address_only_is_not_a_spend_or_output_flag() {
    let tx = v6_pool_flow_transaction(
        None,
        Some(ironwood_shielded_data(
            0,
            ironwood::Flags::ENABLE_CROSS_ADDRESS,
        )),
        vec![],
    );

    assert!(!tx.has_shielded_inputs());
    assert!(!tx.has_shielded_outputs());
    assert_eq!(
        check::has_inputs_and_outputs(&tx),
        Err(TransactionError::NoInputs)
    );
    assert_eq!(
        check::has_enough_ironwood_flags(&tx),
        Err(TransactionError::NotEnoughIronwoodFlags)
    );
}

#[test]
fn orchard_to_ironwood_migration_balances() {
    let (network, height) = nu6_3_test_network_and_height();
    let tx = v6_pool_flow_transaction(
        Some(orchard_shielded_data(10, Flags::ENABLE_SPENDS)),
        Some(ironwood_shielded_data(-10, ironwood::Flags::ENABLE_OUTPUTS)),
        vec![],
    );

    assert_eq!(
        check::disabled_add_to_orchard_pool(&tx, height, &network),
        Ok(())
    );
    assert_eq!(check::has_inputs_and_outputs(&tx), Ok(()));

    let value_balance = tx
        .value_balance(&empty_utxos())
        .expect("valid value balance");

    assert_eq!(
        value_balance.orchard_amount(),
        Amount::<NegativeAllowed>::try_from(10).expect("valid test amount")
    );
    assert_eq!(
        value_balance.ironwood_amount(),
        Amount::<NegativeAllowed>::try_from(-10).expect("valid test amount")
    );
    assert_eq!(
        value_balance.remaining_transaction_value(),
        Ok(Amount::<NonNegative>::zero())
    );
}

#[test]
fn ironwood_withdraw_balances() {
    let tx = v6_pool_flow_transaction(
        None,
        Some(ironwood_shielded_data(10, ironwood::Flags::ENABLE_SPENDS)),
        vec![transparent_output(10)],
    );

    assert_eq!(check::has_inputs_and_outputs(&tx), Ok(()));

    let value_balance = tx
        .value_balance(&empty_utxos())
        .expect("valid value balance");

    assert_eq!(
        value_balance.transparent_amount(),
        Amount::<NegativeAllowed>::try_from(-10).expect("valid test amount")
    );
    assert_eq!(
        value_balance.ironwood_amount(),
        Amount::<NegativeAllowed>::try_from(10).expect("valid test amount")
    );
    assert_eq!(
        value_balance.remaining_transaction_value(),
        Ok(Amount::<NonNegative>::zero())
    );
}

#[test]
fn v5_transaction_with_orchard_actions_has_flags() {
    for net in Network::iter() {
        let mut tx = v5_transactions(net.block_iter())
            .find(|transaction| {
                transaction.inputs().is_empty()
                    && transaction.outputs().is_empty()
                    && transaction.sapling_spends_per_anchor().next().is_none()
                    && transaction.sapling_outputs().next().is_none()
                    && transaction.joinsplit_count() == 0
            })
            .expect("V5 tx with only Orchard actions");

        tx.orchard_shielded_data_mut().unwrap().flags = Flags::empty();

        // The check will fail if the transaction has no flags
        assert_eq!(
            check::has_enough_orchard_flags(&tx),
            Err(TransactionError::NotEnoughFlags)
        );

        // If we add ENABLE_SPENDS flag it will pass.
        tx.orchard_shielded_data_mut().unwrap().flags = Flags::ENABLE_SPENDS;
        assert!(check::has_enough_orchard_flags(&tx).is_ok());

        tx.orchard_shielded_data_mut().unwrap().flags = Flags::empty();

        // If we add ENABLE_OUTPUTS flag instead, it will pass.
        tx.orchard_shielded_data_mut().unwrap().flags = Flags::ENABLE_OUTPUTS;
        assert!(check::has_enough_orchard_flags(&tx).is_ok());

        tx.orchard_shielded_data_mut().unwrap().flags = Flags::empty();

        // If we add BOTH ENABLE_SPENDS and ENABLE_OUTPUTS flags it will pass.
        tx.orchard_shielded_data_mut().unwrap().flags =
            Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS;
        assert!(check::has_enough_orchard_flags(&tx).is_ok());
    }
}

#[test]
fn v5_transaction_with_no_inputs_fails_verification() {
    let (_, output, _) = mock_transparent_transfer(
        Height(1),
        true,
        0,
        Amount::try_from(1).expect("valid value"),
    );

    for net in Network::iter() {
        let transaction = Transaction::V5 {
            inputs: vec![],
            outputs: vec![output.clone()],
            lock_time: LockTime::Height(block::Height(0)),
            expiry_height: NetworkUpgrade::Nu5.activation_height(&net).expect("height"),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            network_upgrade: NetworkUpgrade::Nu5,
        };

        assert_eq!(
            check::has_inputs_and_outputs(&transaction),
            Err(TransactionError::NoInputs)
        );
    }
}

#[test]
fn v5_transaction_with_no_outputs_fails_verification() {
    let (input, _, _) = mock_transparent_transfer(
        Height(1),
        true,
        0,
        Amount::try_from(1).expect("valid value"),
    );

    for net in Network::iter() {
        let transaction = Transaction::V5 {
            inputs: vec![input.clone()],
            outputs: vec![],
            lock_time: LockTime::Height(block::Height(0)),
            expiry_height: NetworkUpgrade::Nu5.activation_height(&net).expect("height"),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            network_upgrade: NetworkUpgrade::Nu5,
        };

        assert_eq!(
            check::has_inputs_and_outputs(&transaction),
            Err(TransactionError::NoOutputs)
        );
    }
}

#[tokio::test]
async fn mempool_request_with_missing_input_is_rejected() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_unit_tests();

    for net in Network::iter() {
        let verifier = Verifier::new_for_tests(&net, state.clone());

        let (height, tx) = transactions_from_blocks(net.block_iter())
            .find(|(_, tx)| {
                tx.version() >= 4
                    && !tx.is_coinbase()
                    && !tx.inputs().is_empty()
                    && !tx.lock_time_is_time()
            })
            .expect(
                "test vectors include a supported non-coinbase transaction with transparent inputs and no time lock",
            );

        let input_outpoint = match tx.inputs()[0] {
            transparent::Input::PrevOut { outpoint, .. } => outpoint,
            transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
        };

        // The fixture needs no median-time lookup, so the missing input is the first query.

        let state_req = state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .map(|responder| responder.respond(zakura_state::Response::UnspentBestChainUtxo(None)));

        let verifier_req = verifier.oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        });

        let (rsp, _) = futures::join!(verifier_req, state_req);

        assert_eq!(rsp, Err(TransactionError::TransparentInputNotFound));
    }
}

/// Only a lookup timeout reports a missing input. A state refusal reports the state as
/// unavailable, so a mempool caller cannot mistake lost capacity for missing data.
#[tokio::test]
async fn mempool_lookup_refusal_stays_distinct_from_a_missing_input() {
    let net = Network::Mainnet;
    // The mempool rejects an unsupported version before it looks up any input.
    let (height, tx) = transactions_from_blocks(net.block_iter())
        .find(|(_, tx)| {
            tx.version() >= 4
                && !tx.is_coinbase()
                && !tx.inputs().is_empty()
                && !tx.lock_time_is_time()
        })
        .expect(
            "test vectors include a supported non-coinbase transaction with transparent inputs and no time lock",
        );

    for elapsed in [false, true] {
        let state = service_fn(move |_: zakura_state::Request| async move {
            Err::<zakura_state::Response, BoxError>(if elapsed {
                tower::timeout::error::Elapsed::new().into()
            } else {
                zakura_node_services::block_memory::AdmissionFailure::Capacity.into()
            })
        });
        let error = Verifier::new_for_tests(&net, state)
            .oneshot(Request::Mempool {
                transaction: tx.clone().into(),
                height,
            })
            .await
            .unwrap_err();
        if elapsed {
            assert_eq!(error, TransactionError::TransparentInputNotFound);
        } else {
            assert!(
                matches!(error, TransactionError::StateUnavailable(_)),
                "{error}"
            );
        }
    }
}

/// A present transparent input with an unlocked lock time is accepted.
#[tokio::test]
async fn mempool_request_with_present_input_is_accepted() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let tx = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    assert!(
        verifier_response.is_ok(),
        "expected successful verification, got: {verifier_response:?}"
    );
}

#[tokio::test]
async fn mempool_request_with_invalid_lock_time_is_rejected() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let tx = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::max_lock_time_timestamp(),
        expiry_height: height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::BestChainNextMedianTimePast)
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::BestChainNextMedianTimePast(
                DateTime32::from(
                    u32::try_from(LockTime::MIN_TIMESTAMP).expect("min time is valid"),
                ),
            ));

        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    assert_eq!(
        verifier_response,
        Err(TransactionError::LockedUntilAfterBlockTime(
            Utc.timestamp_opt(u32::MAX.into(), 0).unwrap()
        ))
    );
}

#[tokio::test]
async fn mempool_request_with_lock_time_max_sequence_number_is_accepted() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (mut input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    // Ignore the lock time.
    input.set_sequence(u32::MAX);

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let tx = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::max_lock_time_timestamp(),
        expiry_height: height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    assert!(
        verifier_response.is_ok(),
        "expected successful verification, got: {verifier_response:?}"
    );
}

#[tokio::test]
async fn mempool_request_with_past_lock_time_is_accepted() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let tx = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::min_lock_time_timestamp(),
        expiry_height: height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::BestChainNextMedianTimePast)
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::BestChainNextMedianTimePast(
                DateTime32::MAX,
            ));

        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    assert!(
        verifier_response.is_ok(),
        "expected successful verification, got: {verifier_response:?}"
    );
}

#[tokio::test]
async fn mempool_request_with_unmined_output_spends_is_accepted() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let mempool: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let (mempool_setup_tx, mempool_setup_rx) = tokio::sync::oneshot::channel();
    let verifier = Verifier::new(&Network::Mainnet, state.clone(), mempool_setup_rx);
    mempool_setup_tx
        .send(mempool.clone())
        .ok()
        .expect("send should succeed");

    let height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let tx = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::min_lock_time_timestamp(),
        expiry_height: height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::BestChainNextMedianTimePast)
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::BestChainNextMedianTimePast(
                DateTime32::MAX,
            ));

        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(None));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let mut mempool_clone = mempool.clone();
    tokio::spawn(async move {
        mempool_clone
            .expect_request(mempool::Request::AwaitOutput(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(mempool::Response::UnspentOutput(
                transparent::CreatedOutput::Legacy(
                    known_utxos
                        .get(&input_outpoint)
                        .expect("input outpoint should exist in known_utxos")
                        .utxo
                        .output
                        .clone(),
                ),
            ));
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    assert!(
        verifier_response.is_ok(),
        "expected successful verification, got: {verifier_response:?}"
    );

    let crate::transaction::Response::Mempool {
        transaction: _,
        spent_mempool_outpoints,
    } = verifier_response.expect("already checked that response is ok")
    else {
        panic!("unexpected response variant from transaction verifier for Mempool request")
    };

    assert_eq!(
        spent_mempool_outpoints,
        vec![input_outpoint],
        "spent_mempool_outpoints in tx verifier response should match input_outpoint"
    );

    // Polled only for the AwaitOutput request. The mempool's downloader, not the verifier,
    // wakes the mempool to add verified transactions.
    assert_eq!(
        mempool.poll_count(),
        1,
        "the mempool service should have been polled once"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dont_skip_verification_of_block_transactions_in_mempool() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let mempool: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let (mempool_setup_tx, mempool_setup_rx) = tokio::sync::oneshot::channel();
    let verifier = Verifier::new(&Network::Mainnet, state.clone(), mempool_setup_rx);
    let verifier = Buffer::new(verifier, 1);

    mempool_setup_tx
        .send(mempool.clone())
        .ok()
        .expect("send should succeed");

    let height = NetworkUpgrade::Nu6
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu6,
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::min_lock_time_timestamp(),
        expiry_height: height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let tx_id = tx.unmined_id();
    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    let mut state_clone = state.clone();
    tokio::spawn(async move {
        state_clone
            .expect_request(zakura_state::Request::BestChainNextMedianTimePast)
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::BestChainNextMedianTimePast(
                DateTime32::MAX,
            ));

        state_clone
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(None));

        state_clone
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let utxo = known_utxos
        .get(&input_outpoint)
        .expect("input outpoint should exist in known_utxos")
        .utxo
        .clone();

    let mut mempool_clone = mempool.clone();
    let output = transparent::CreatedOutput::Legacy(utxo.output.clone());
    tokio::spawn(async move {
        mempool_clone
            .expect_request(mempool::Request::AwaitOutput(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(mempool::Response::UnspentOutput(output));
    });

    // Briefly yield and sleep so the spawned task can first expect an await output request.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    let verifier_response = verifier
        .clone()
        .oneshot(Request::Mempool {
            transaction: tx.clone().into(),
            height,
        })
        .await;

    assert!(
        verifier_response.is_ok(),
        "expected successful verification, got: {verifier_response:?}"
    );

    let crate::transaction::Response::Mempool {
        transaction: _,
        spent_mempool_outpoints,
    } = verifier_response.expect("already checked that response is ok")
    else {
        panic!("unexpected response variant from transaction verifier for Mempool request")
    };

    assert_eq!(
        spent_mempool_outpoints,
        vec![input_outpoint],
        "spent_mempool_outpoints in tx verifier response should match input_outpoint"
    );

    let make_request = |known_outpoint_hashes| Request::Block {
        transaction_id: tx_id,
        transaction: Arc::new(tx).into(),
        known_outpoint_hashes,
        known_utxos: Arc::new(HashMap::new()),
        parent_utxos: Arc::new(HashMap::new()),
        height,
        time: Utc::now(),
    };

    // Both block requests go through full verification (no mempool bypass), so each
    // calls AwaitUtxo on the state service. Pair each request with its response before
    // starting the next request so the mock cannot miss the second call.
    let first_verification = tokio::spawn(
        verifier
            .clone()
            .oneshot(make_request.clone()(Arc::new([input_outpoint.hash].into()))),
    );
    state
        .expect_request(zakura_state::Request::AwaitUtxo(input_outpoint))
        .await
        .expect("verifier should call mock state service with correct request")
        .respond(zakura_state::Response::Utxo(utxo.clone()));

    let crate::transaction::Response::Block { .. } = first_verification
        .await
        .expect("block verification task should not panic")
        .expect("should succeed after calling state service")
    else {
        panic!("unexpected response variant from transaction verifier for Block request")
    };

    let second_verification = tokio::spawn(
        verifier
            .clone()
            .oneshot(make_request(Arc::new(HashSet::new()))),
    );
    state
        .expect_request(zakura_state::Request::AwaitUtxo(input_outpoint))
        .await
        .expect("verifier should call mock state service with correct request")
        .respond(zakura_state::Response::Utxo(utxo));

    let crate::transaction::Response::Block { .. } = second_verification
        .await
        .expect("block verification task should not panic")
        .expect("should succeed after calling state service")
    else {
        panic!("unexpected response variant from transaction verifier for Block request")
    };

    // Polled only for the AwaitOutput request. The mempool's downloader, not the verifier,
    // wakes the mempool to add verified transactions.
    assert_eq!(
        mempool.poll_count(),
        1,
        "the mempool service should have been polled once"
    );
}

/// Tests that calls to the transaction verifier with a mempool request that spends
/// immature coinbase outputs will return an error.
#[tokio::test]
async fn mempool_request_with_immature_spend_is_rejected() {
    let _init_guard = zakura_test::init();

    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let tx = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::min_lock_time_timestamp(),
        expiry_height: height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    let spend_restriction = tx.coinbase_spend_restriction(&Network::Mainnet, height);

    let coinbase_spend_height = Height(5);

    let utxo = known_utxos
        .get(&input_outpoint)
        .map(|utxo| {
            let mut utxo = utxo.utxo.clone();
            utxo.height = coinbase_spend_height;
            utxo.from_coinbase = true;
            utxo
        })
        .expect("known_utxos should contain the outpoint");

    let expected_error =
        zakura_state::check::transparent_coinbase_spend(input_outpoint, spend_restriction, &utxo)
            .map_err(Box::new)
            .map_err(TransactionError::ValidateContextError)
            .expect_err("check should fail");

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::BestChainNextMedianTimePast)
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::BestChainNextMedianTimePast(
                DateTime32::MAX,
            ));

        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos.get(&input_outpoint).map(|utxo| {
                    let mut utxo = utxo.utxo.clone();
                    utxo.height = coinbase_spend_height;
                    utxo.from_coinbase = true;
                    utxo
                }),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await
        .expect_err("verification of transaction with immature spend should fail");

    assert_eq!(
        verifier_response, expected_error,
        "expected to fail verification, got: {verifier_response:?}"
    );
}

/// Tests that calls to the transaction verifier with a mempool request that spends
/// mature coinbase outputs to transparent outputs will return Ok() on Regtest.
#[tokio::test]
async fn mempool_request_with_transparent_coinbase_spend_is_accepted_on_regtest() {
    let _init_guard = zakura_test::init();

    let network = Network::new_regtest(
        ConfiguredActivationHeights {
            canopy: Some(1),
            nu5: Some(100),
            nu6: Some(1_000),
            ..Default::default()
        }
        .into(),
    );
    let mut state: MockService<_, _, _, _> = MockService::build().for_unit_tests();
    let verifier = Verifier::new_for_tests(&network, state.clone());

    let height = NetworkUpgrade::Nu6
        .activation_height(&network)
        .expect("NU6 activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    // Create a non-coinbase V5 tx with the last valid expiry height.
    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu6,
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::min_lock_time_timestamp(),
        expiry_height: height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    let spend_restriction = tx.coinbase_spend_restriction(&network, height);

    assert_eq!(
        spend_restriction,
        CoinbaseSpendRestriction::CheckCoinbaseMaturity {
            spend_height: height
        }
    );

    let coinbase_spend_height = Height(5);

    let utxo = known_utxos
        .get(&input_outpoint)
        .map(|utxo| {
            let mut utxo = utxo.utxo.clone();
            utxo.height = coinbase_spend_height;
            utxo.from_coinbase = true;
            utxo
        })
        .expect("known_utxos should contain the outpoint");

    zakura_state::check::transparent_coinbase_spend(input_outpoint, spend_restriction, &utxo)
        .expect("check should pass");

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::BestChainNextMedianTimePast)
            .await
            .respond(zakura_state::Response::BestChainNextMedianTimePast(
                DateTime32::MAX,
            ));

        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .respond(zakura_state::Response::UnspentBestChainUtxo(Some(utxo)));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await
        .expect("verification of transaction with mature spend to transparent outputs should pass");
}

/// Tests that errors from the read state service are correctly converted into
/// transaction verifier errors.
#[tokio::test]
async fn state_error_converted_correctly() {
    use zakura_state::DuplicateNullifierError;

    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let tx = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    let make_validate_context_error =
        || sprout::Nullifier([0; 32].into()).duplicate_nullifier_error(true);

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(Err::<zakura_state::Response, zakura_state::BoxError>(
                make_validate_context_error().into(),
            ));
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    let transaction_error =
        verifier_response.expect_err("expected failed verification, got: {verifier_response:?}");

    assert_eq!(
        TransactionError::from(make_validate_context_error()),
        transaction_error,
        "expected matching state and transaction errors"
    );

    let state_error = zakura_state::BoxError::from(make_validate_context_error())
        .downcast::<ValidateContextError>()
        .map(|boxed| TransactionError::from(*boxed))
        .expect("downcast should succeed");

    assert_eq!(
        state_error, transaction_error,
        "expected matching state and transaction errors"
    );

    let TransactionError::ValidateContextError(propagated_validate_context_error) =
        transaction_error
    else {
        panic!("should be a ValidateContextError variant");
    };

    assert_eq!(
        *propagated_validate_context_error,
        make_validate_context_error(),
        "expected matching state and transaction errors"
    );
}

#[test]
fn v5_coinbase_transaction_without_enable_spends_flag_passes_validation() {
    for net in Network::iter() {
        let mut tx = v5_transactions(net.block_iter())
            .find(|transaction| transaction.is_coinbase())
            .expect("V5 coinbase tx");

        let shielded_data = insert_fake_orchard_shielded_data(&mut tx);

        assert!(!shielded_data.flags.contains(Flags::ENABLE_SPENDS));

        assert!(check::coinbase_tx_no_prevout_joinsplit_spend(&tx).is_ok());
    }
}

#[test]
fn v5_coinbase_transaction_with_enable_spends_flag_fails_validation() {
    for net in Network::iter() {
        let mut tx = v5_transactions(net.block_iter())
            .find(|transaction| transaction.is_coinbase())
            .expect("V5 coinbase tx");

        let shielded_data = insert_fake_orchard_shielded_data(&mut tx);

        assert!(!shielded_data.flags.contains(Flags::ENABLE_SPENDS));

        shielded_data.flags = Flags::ENABLE_SPENDS;

        assert_eq!(
            check::coinbase_tx_no_prevout_joinsplit_spend(&tx),
            Err(TransactionError::CoinbaseHasEnableSpendsOrchard)
        );
    }
}

#[tokio::test]
async fn v5_transaction_is_rejected_before_nu5_activation() {
    let sapling = NetworkUpgrade::Sapling;

    for net in Network::iter() {
        let verifier = Verifier::new_for_tests(
            &net,
            service_fn(|_| async { unreachable!("Service should not be called") }),
        );

        let tx = v5_transactions(net.block_iter()).next().expect("V5 tx");

        assert_eq!(
            verifier
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: Arc::new(tx).into(),
                    known_utxos: Arc::new(HashMap::new()),
                    parent_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    height: sapling.activation_height(&net).expect("height"),
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await,
            Err(TransactionError::UnsupportedByNetworkUpgrade(5, sapling))
        );
    }
}

#[tokio::test]
async fn v5_transaction_is_accepted_after_nu5_activation() {
    let _init_guard = zakura_test::init();

    for net in Network::iter() {
        let state = service_fn(|_| async { unreachable!("Service should not be called") });
        let tx = v5_transactions(net.block_iter()).next().expect("V5 tx");
        let tx_height = tx.expiry_height().expect("V5 must have expiry_height");
        let expected = tx.unmined_id();

        assert!(tx_height >= NetworkUpgrade::Nu5.activation_height(&net).expect("height"));

        let verif_res = Verifier::new_for_tests(&net, state)
            .oneshot(Request::Block {
                transaction_id: tx.unmined_id(),
                transaction: Arc::new(tx).into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height: tx_height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(verif_res.expect("success").tx_id(), expected);
    }
}

/// Test if V4 transaction with transparent funds is accepted.
#[tokio::test]
async fn v4_transaction_with_transparent_transfer_is_accepted() {
    let network = Network::Mainnet;

    let canopy_activation_height = NetworkUpgrade::Canopy
        .activation_height(&network)
        .expect("Canopy activation height is specified");

    let transaction_block_height =
        (canopy_activation_height + 10).expect("transaction block height is too large");

    let fake_source_fund_height =
        (transaction_block_height - 1).expect("fake source fund block height is too small");

    // Create a fake transparent transfer that should succeed
    let (input, output, known_utxos) = mock_transparent_transfer(
        fake_source_fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // Create a V4 transaction
    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: (transaction_block_height + 1).expect("expiry height is too large"),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let transaction_hash = transaction.unmined_id();

    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: transaction_block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result.expect("unexpected error response").tx_id(),
        transaction_hash
    );
}

/// Tests if a non-coinbase V4 transaction with the last valid expiry height is
/// accepted.
#[tokio::test]
async fn v4_transaction_with_last_valid_expiry_height() {
    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state_service);

    let block_height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");
    let fund_height = (block_height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // Create a non-coinbase V4 tx with the last valid expiry height.
    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height: block_height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result.expect("unexpected error response").tx_id(),
        transaction.unmined_id()
    );
}

/// Tests if a coinbase V4 transaction with an expiry height lower than the
/// block height is accepted.
///
/// Note that an expiry height lower than the block height is considered
/// *expired* for *non-coinbase* transactions.
#[tokio::test]
async fn v4_coinbase_transaction_with_low_expiry_height() {
    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state_service);

    let block_height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");

    let (input, output) = mock_coinbase_transparent_output(block_height);

    // This is a correct expiry height for coinbase V4 transactions.
    let expiry_height = (block_height - 1).expect("original block height is too small");

    // Create a coinbase V4 tx.
    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result.expect("unexpected error response").tx_id(),
        transaction.unmined_id()
    );
}

/// Tests if an expired non-coinbase V4 transaction is rejected.
#[tokio::test]
async fn v4_transaction_with_too_low_expiry_height() {
    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state_service);

    let block_height = NetworkUpgrade::Canopy
        .activation_height(&Network::Mainnet)
        .expect("Canopy activation height is specified");

    let fund_height = (block_height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // This expiry height is too low so that the tx should seem expired to the verifier.
    let expiry_height = (block_height - 1).expect("original block height is too small");

    // Create a non-coinbase V4 tx.
    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result,
        Err(TransactionError::ExpiredTransaction {
            expiry_height,
            block_height,
            transaction_hash: transaction.hash(),
        })
    );
}

/// Tests if a non-coinbase V4 transaction with an expiry height exceeding the
/// maximum is rejected.
#[tokio::test]
async fn v4_transaction_with_exceeding_expiry_height() {
    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state_service);

    let block_height = block::Height::MAX;

    let fund_height = (block_height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // This expiry height exceeds the maximum defined by the specification.
    let expiry_height = block::Height(500_000_000);

    // Create a non-coinbase V4 tx.
    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result,
        Err(TransactionError::MaximumExpiryHeight {
            expiry_height,
            is_coinbase: false,
            block_height,
            transaction_hash: transaction.hash(),
        })
    );
}

/// Tests if a coinbase V4 transaction with an expiry height exceeding the
/// maximum is rejected.
#[tokio::test]
async fn v4_coinbase_transaction_with_exceeding_expiry_height() {
    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state_service);

    // Use an arbitrary pre-NU5 block height.
    // It can't be NU5-onward because the expiry height limit is not enforced
    // for coinbase transactions (it needs to match the block height instead),
    // which is what is used in this test.
    let block_height = (NetworkUpgrade::Nu5
        .activation_height(&Network::Mainnet)
        .expect("NU5 height must be set")
        - 1)
    .expect("will not underflow");

    let (input, output) = mock_coinbase_transparent_output(block_height);

    // This expiry height exceeds the maximum defined by the specification.
    let expiry_height = block::Height(500_000_000);

    // Create a coinbase V4 tx.
    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result,
        Err(TransactionError::MaximumExpiryHeight {
            expiry_height,
            is_coinbase: true,
            block_height,
            transaction_hash: transaction.hash(),
        })
    );
}

/// Test if V4 coinbase transaction is accepted.
#[tokio::test]
async fn v4_coinbase_transaction_is_accepted() {
    let network = Network::Mainnet;

    let canopy_activation_height = NetworkUpgrade::Canopy
        .activation_height(&network)
        .expect("Canopy activation height is specified");

    let transaction_block_height =
        (canopy_activation_height + 10).expect("transaction block height is too large");

    // Create a fake transparent coinbase that should succeed
    let (input, output) = mock_coinbase_transparent_output(transaction_block_height);

    // Create a V4 coinbase transaction
    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: transaction_block_height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let transaction_hash = transaction.unmined_id();

    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction).into(),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: transaction_block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result.expect("unexpected error response").tx_id(),
        transaction_hash
    );
}

/// Test if V4 transaction with transparent funds is rejected if the source script prevents it.
///
/// This test simulates the case where the script verifier rejects the transaction because the
/// script prevents spending the source UTXO.
#[tokio::test]
async fn v4_transaction_with_transparent_transfer_is_rejected_by_the_script() {
    let network = Network::Mainnet;

    let canopy_activation_height = NetworkUpgrade::Canopy
        .activation_height(&network)
        .expect("Canopy activation height is specified");

    let transaction_block_height =
        (canopy_activation_height + 10).expect("transaction block height is too large");

    let fake_source_fund_height =
        (transaction_block_height - 1).expect("fake source fund block height is too small");

    // Create a fake transparent transfer that should not succeed
    let (input, output, known_utxos) = mock_transparent_transfer(
        fake_source_fund_height,
        false,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // Create a V4 transaction
    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: (transaction_block_height + 1).expect("expiry height is too large"),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: transaction_block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result,
        Err(TransactionError::Script(
            zakura_script::Error::ScriptInvalid
        ))
    );
}

/// Test if V4 transaction with an internal double spend of transparent funds is rejected.
#[tokio::test]
async fn v4_transaction_with_conflicting_transparent_spend_is_rejected() {
    let network = Network::Mainnet;

    let canopy_activation_height = NetworkUpgrade::Canopy
        .activation_height(&network)
        .expect("Canopy activation height is specified");

    let transaction_block_height =
        (canopy_activation_height + 10).expect("transaction block height is too large");

    let fake_source_fund_height =
        (transaction_block_height - 1).expect("fake source fund block height is too small");

    // Create a fake transparent transfer that should succeed
    let (input, output, known_utxos) = mock_transparent_transfer(
        fake_source_fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // Create a V4 transaction
    let transaction = Transaction::V4 {
        inputs: vec![input.clone(), input.clone()],
        outputs: vec![output],
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: (transaction_block_height + 1).expect("expiry height is too large"),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: transaction_block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    let expected_outpoint = input.outpoint().expect("Input should have an outpoint");

    assert_eq!(
        result,
        Err(TransactionError::DuplicateTransparentSpend(
            expected_outpoint
        ))
    );
}

/// Test if V4 transaction with a joinsplit that has duplicate nullifiers is rejected.
#[test]
fn v4_transaction_with_conflicting_sprout_nullifier_inside_joinsplit_is_rejected() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let canopy_activation_height = NetworkUpgrade::Canopy
            .activation_height(&network)
            .expect("Canopy activation height is specified");

        let transaction_block_height =
            (canopy_activation_height + 10).expect("transaction block height is too large");

        // Create a fake Sprout join split
        let mut joinsplit_data = mock_sprout_join_split_data();

        // Make both nullifiers the same inside the joinsplit transaction
        let duplicate_nullifier = joinsplit_data.first.nullifiers[0];
        joinsplit_data.first.nullifiers[1] = duplicate_nullifier;

        // Create a V4 transaction
        let transaction = Transaction::V4 {
            inputs: vec![],
            outputs: vec![],
            lock_time: LockTime::Height(block::Height(0)),
            expiry_height: (transaction_block_height + 1).expect("expiry height is too large"),
            joinsplit_data: Some(Box::new(joinsplit_data)),
            sapling_shielded_data: None,
        };

        // `check::spend_conflicts` rejects the duplicate before any signature is
        // checked, so the JoinSplit signature can stay unsigned.

        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: Arc::new(transaction).into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height: transaction_block_height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result,
            Err(TransactionError::DuplicateSproutNullifier(
                duplicate_nullifier
            ))
        );
    });
}

/// Test if V4 transaction with duplicate nullifiers across joinsplits is rejected.
#[test]
fn v4_transaction_with_conflicting_sprout_nullifier_across_joinsplits_is_rejected() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let canopy_activation_height = NetworkUpgrade::Canopy
            .activation_height(&network)
            .expect("Canopy activation height is specified");

        let transaction_block_height =
            (canopy_activation_height + 10).expect("transaction block height is too large");

        // Create a fake Sprout join split
        let mut joinsplit_data = mock_sprout_join_split_data();

        // Duplicate a nullifier from the created joinsplit
        let duplicate_nullifier = joinsplit_data.first.nullifiers[1];

        // Add a new joinsplit with the duplicate nullifier
        let mut new_joinsplit = joinsplit_data.first.clone();
        new_joinsplit.nullifiers[0] = duplicate_nullifier;
        new_joinsplit.nullifiers[1] = sprout::note::Nullifier([2u8; 32].into());

        joinsplit_data.rest.push(new_joinsplit);

        // Create a V4 transaction
        let transaction = Transaction::V4 {
            inputs: vec![],
            outputs: vec![],
            lock_time: LockTime::Height(block::Height(0)),
            expiry_height: (transaction_block_height + 1).expect("expiry height is too large"),
            joinsplit_data: Some(Box::new(joinsplit_data)),
            sapling_shielded_data: None,
        };

        // `check::spend_conflicts` rejects the duplicate before any signature is
        // checked, so the JoinSplit signature can stay unsigned.

        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: Arc::new(transaction).into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height: transaction_block_height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result,
            Err(TransactionError::DuplicateSproutNullifier(
                duplicate_nullifier
            ))
        );
    });
}

/// Test if V5 transaction with transparent funds is accepted.
#[tokio::test]
async fn v5_transaction_with_transparent_transfer_is_accepted() {
    let network = Network::new_default_testnet();
    let network_upgrade = NetworkUpgrade::Nu5;

    let nu5_activation_height = network_upgrade
        .activation_height(&network)
        .expect("NU5 activation height is specified");

    let transaction_block_height =
        (nu5_activation_height + 10).expect("transaction block height is too large");

    let fake_source_fund_height =
        (transaction_block_height - 1).expect("fake source fund block height is too small");

    // Create a fake transparent transfer that should succeed
    let (input, output, known_utxos) = mock_transparent_transfer(
        fake_source_fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // Create a V5 transaction
    let transaction = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: (transaction_block_height + 1).expect("expiry height is too large"),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        network_upgrade,
    };

    let transaction_hash = transaction.unmined_id();

    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: transaction_block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result.expect("unexpected error response").tx_id(),
        transaction_hash
    );
}

/// Parent caches request only omitted outputs and preserve input order across cache gaps.
#[tokio::test]
async fn block_transaction_with_parent_utxos_skips_state_lookups() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for retained_indices in [&[][..], &[0][..], &[0, 1][..], &[0, 1, 2][..], &[1][..]] {
        let network = Network::new_default_testnet();
        let network_upgrade = NetworkUpgrade::Nu5;
        let transaction_block_height = (network_upgrade
            .activation_height(&network)
            .expect("NU5 activation height is specified")
            + 10)
            .expect("transaction block height is valid");
        let source_height = (transaction_block_height - 1).expect("source block height is valid");

        let mut inputs = Vec::new();
        let mut parent_utxos = HashMap::new();
        for index in 0..3 {
            let (mut input, _, mut utxos) = mock_transparent_transfer(
                source_height,
                true,
                index,
                Amount::try_from(1).expect("valid value"),
            );
            // Each input must unlock its own output, so reordered outputs fail verification.
            let value = u8::try_from(index + 1).expect("three input values fit in a byte");
            let transparent::Input::PrevOut { unlock_script, .. } = &mut input else {
                unreachable!("the fixture spends a previous output");
            };
            *unlock_script = transparent::Script::new(&[1, value]);
            for utxo in utxos.values_mut() {
                // Push the matching value, then OP_EQUAL.
                utxo.utxo.output.lock_script = transparent::Script::new(&[1, value, 0x87]);
            }
            inputs.push(input);
            parent_utxos.extend(
                utxos
                    .into_iter()
                    .map(|(outpoint, utxo)| (outpoint, utxo.utxo)),
            );
        }
        let transaction = Transaction::V5 {
            inputs,
            outputs: vec![transparent_output(1)],
            lock_time: LockTime::Height(block::Height(0)),
            expiry_height: (transaction_block_height + 1).expect("expiry height is valid"),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            network_upgrade,
        };
        let transaction_hash = transaction.unmined_id();

        let mut uncached = HashMap::new();
        for (index, input) in transaction.inputs().iter().enumerate() {
            if retained_indices.contains(&index) {
                continue;
            }
            let outpoint = input.outpoint().expect("all inputs spend parent outputs");
            uncached.insert(outpoint, parent_utxos.remove(&outpoint).unwrap());
        }
        let uncached = Arc::new(uncached);
        let reads = Arc::new(AtomicUsize::new(0));
        let state_reads = reads.clone();
        let state_service = service_fn(move |request: zakura_state::Request| {
            let uncached = uncached.clone();
            let reads = state_reads.clone();
            async move {
                let zakura_state::Request::AwaitUtxo(outpoint) = request else {
                    panic!("only uncached inputs require a state lookup: {request:?}");
                };
                let utxo = uncached
                    .get(&outpoint)
                    .expect("retained inputs must not be reread");
                reads.fetch_add(1, Ordering::Relaxed);
                Ok::<_, BoxError>(zakura_state::Response::Utxo(utxo.clone()))
            }
        });
        let verifier = Verifier::new_for_tests(&network, state_service);

        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: Arc::new(transaction).into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(parent_utxos),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height: transaction_block_height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result.expect("the transaction verifies").tx_id(),
            transaction_hash
        );
        assert_eq!(reads.load(Ordering::Relaxed), 3 - retained_indices.len());
    }
}

/// Tests if a non-coinbase V5 transaction with the last valid expiry height is
/// accepted.
#[tokio::test]
async fn v5_transaction_with_last_valid_expiry_height() {
    let network = Network::new_default_testnet();
    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let block_height = NetworkUpgrade::Nu5
        .activation_height(&network)
        .expect("Nu5 activation height for testnet is specified");
    let fund_height = (block_height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // Create a non-coinbase V5 tx with the last valid expiry height.
    let transaction = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height: block_height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        network_upgrade: NetworkUpgrade::Nu5,
    };

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result.expect("unexpected error response").tx_id(),
        transaction.unmined_id()
    );
}

/// Tests that a coinbase V5 transaction is accepted only if its expiry height
/// is equal to the height of the block the transaction belongs to.
#[tokio::test]
async fn v5_coinbase_transaction_expiry_height() {
    // Keep this expiry-height test independent of future NU7 activation heights.
    let network = configured_network_with_nu7(None);
    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);
    let verifier = Buffer::new(verifier, 10);

    let block_height = NetworkUpgrade::Nu5
        .activation_height(&network)
        .expect("Nu5 activation height for testnet is specified");

    let (input, output) = mock_coinbase_transparent_output(block_height);

    // Create a coinbase V5 tx with an expiry height that matches the height of
    // the block. Note that this is the only valid expiry height for a V5
    // coinbase tx.
    let transaction = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height: block_height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        network_upgrade: NetworkUpgrade::Nu5,
    };

    let result = verifier
        .clone()
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result.expect("unexpected error response").tx_id(),
        transaction.unmined_id()
    );

    // Increment the expiry height so that it becomes invalid.
    let new_expiry_height = (block_height + 1).expect("transaction block height is too large");
    let mut new_transaction = transaction.clone();

    *new_transaction.expiry_height_mut() = new_expiry_height;

    let result = verifier
        .clone()
        .oneshot(Request::Block {
            transaction_id: new_transaction.unmined_id(),
            transaction: Arc::new(new_transaction.clone()).into(),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await
        .map_err(|err| {
            *err.downcast()
                .expect("error type should be TransactionError")
        });

    assert_eq!(
        result,
        Err(TransactionError::CoinbaseExpiryBlockHeight {
            expiry_height: Some(new_expiry_height),
            block_height,
            transaction_hash: new_transaction.hash(),
        })
    );

    // Decrement the expiry height so that it becomes invalid.
    let new_expiry_height = (block_height - 1).expect("transaction block height is too low");
    let mut new_transaction = transaction.clone();

    *new_transaction.expiry_height_mut() = new_expiry_height;

    let result = verifier
        .clone()
        .oneshot(Request::Block {
            transaction_id: new_transaction.unmined_id(),
            transaction: Arc::new(new_transaction.clone()).into(),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await
        .map_err(|err| {
            *err.downcast()
                .expect("error type should be TransactionError")
        });

    assert_eq!(
        result,
        Err(TransactionError::CoinbaseExpiryBlockHeight {
            expiry_height: Some(new_expiry_height),
            block_height,
            transaction_hash: new_transaction.hash(),
        })
    );

    // Test with matching heights again, but using a very high value
    // that is greater than the limit for non-coinbase transactions,
    // to ensure the limit is not being enforced for coinbase transactions.
    let new_expiry_height = Height::MAX;
    let mut new_transaction = transaction.clone();

    *new_transaction.expiry_height_mut() = new_expiry_height;

    // Setting the new expiry height as the block height will activate NU6, so we need to set NU6
    // for the tx as well.
    let height = new_expiry_height;
    new_transaction
        .update_network_upgrade(NetworkUpgrade::current(&network, height))
        .expect("updating the network upgrade for a V5 tx should succeed");

    let verification_result = verifier
        .clone()
        .oneshot(Request::Block {
            transaction_id: new_transaction.unmined_id(),
            transaction: Arc::new(new_transaction.clone()).into(),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        verification_result
            .expect("successful verification")
            .tx_id(),
        new_transaction.unmined_id()
    );
}

/// Tests if an expired non-coinbase V5 transaction is rejected.
#[tokio::test]
async fn v5_transaction_with_too_low_expiry_height() {
    let network = Network::new_default_testnet();

    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let block_height = NetworkUpgrade::Nu5
        .activation_height(&network)
        .expect("Nu5 activation height for testnet is specified");
    let fund_height = (block_height - 1).expect("fake source fund block height is too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // This expiry height is too low so that the tx should seem expired to the verifier.
    let expiry_height = (block_height - 1).expect("original block height is too small");

    // Create a non-coinbase V5 tx.
    let transaction = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        network_upgrade: NetworkUpgrade::Nu5,
    };

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result,
        Err(TransactionError::ExpiredTransaction {
            expiry_height,
            block_height,
            transaction_hash: transaction.hash(),
        })
    );
}

/// Tests if a non-coinbase V5 transaction with an expiry height exceeding the maximum is rejected.
#[tokio::test]
async fn v5_transaction_with_exceeding_expiry_height() {
    let state = service_fn(|_| async { unreachable!("State service should not be called") });

    let height_max = block::Height::MAX;

    let (input, output, known_utxos) = mock_transparent_transfer(
        height_max.previous().expect("valid height"),
        true,
        0,
        Amount::try_from(1).expect("valid amount"),
    );

    // This expiry height exceeds the maximum defined by the specification.
    let expiry_height = block::Height(500_000_000);

    // Create a non-coinbase V5 tx.
    let transaction = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        network_upgrade: NetworkUpgrade::Nu6_3,
    };

    let transaction_hash = transaction.hash();

    // Keep this expiry-height test independent of future NU7 activation heights.
    let network = configured_network_with_nu7(None);
    let verification_result = Verifier::new_for_tests(&network, state)
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: height_max,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        verification_result,
        Err(TransactionError::MaximumExpiryHeight {
            expiry_height,
            is_coinbase: false,
            block_height: height_max,
            transaction_hash,
        })
    );
}

/// Test if V5 coinbase transaction is accepted.
#[tokio::test]
async fn v5_coinbase_transaction_is_accepted() {
    let network = Network::new_default_testnet();
    let network_upgrade = NetworkUpgrade::Nu5;

    let nu5_activation_height = network_upgrade
        .activation_height(&network)
        .expect("NU5 activation height is specified");

    let transaction_block_height =
        (nu5_activation_height + 10).expect("transaction block height is too large");

    // Create a fake transparent coinbase that should succeed
    let (input, output) = mock_coinbase_transparent_output(transaction_block_height);
    let known_utxos = HashMap::new();

    // Create a V5 coinbase transaction
    let transaction = Transaction::V5 {
        network_upgrade,
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: transaction_block_height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let transaction_hash = transaction.unmined_id();

    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: transaction_block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result.expect("unexpected error response").tx_id(),
        transaction_hash
    );
}

/// Test if V5 transaction with transparent funds is rejected if the source script prevents it.
///
/// This test simulates the case where the script verifier rejects the transaction because the
/// script prevents spending the source UTXO.
#[tokio::test]
async fn v5_transaction_with_transparent_transfer_is_rejected_by_the_script() {
    let network = Network::new_default_testnet();
    let network_upgrade = NetworkUpgrade::Nu5;

    let nu5_activation_height = network_upgrade
        .activation_height(&network)
        .expect("NU5 activation height is specified");

    let transaction_block_height =
        (nu5_activation_height + 10).expect("transaction block height is too large");

    let fake_source_fund_height =
        (transaction_block_height - 1).expect("fake source fund block height is too small");

    // Create a fake transparent transfer that should not succeed
    let (input, output, known_utxos) = mock_transparent_transfer(
        fake_source_fund_height,
        false,
        0,
        Amount::try_from(1).expect("invalid value"),
    );

    // Create a V5 transaction
    let transaction = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: (transaction_block_height + 1).expect("expiry height is too large"),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        network_upgrade,
    };

    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called") });
    let verifier = Verifier::new_for_tests(&network, state_service);

    let result = verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height: transaction_block_height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

    assert_eq!(
        result,
        Err(TransactionError::Script(
            zakura_script::Error::ScriptInvalid
        ))
    );
}

/// Test if V5 transaction with an internal double spend of transparent funds is rejected.
#[tokio::test]
async fn v5_transaction_with_conflicting_transparent_spend_is_rejected() {
    for network in Network::iter() {
        let canopy_activation_height = NetworkUpgrade::Canopy
            .activation_height(&network)
            .expect("Canopy activation height is specified");

        let height = (canopy_activation_height + 10).expect("valid height");

        // Create a fake transparent transfer that should succeed
        let (input, output, known_utxos) = mock_transparent_transfer(
            height.previous().expect("valid height"),
            true,
            0,
            Amount::try_from(1).expect("valid amount"),
        );

        let transaction = Transaction::V5 {
            inputs: vec![input.clone(), input.clone()],
            outputs: vec![output],
            lock_time: LockTime::Height(block::Height(0)),
            expiry_height: height.next().expect("valid height"),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            network_upgrade: NetworkUpgrade::Canopy,
        };

        let state = service_fn(|_| async { unreachable!("State service should not be called") });

        let verification_result = Verifier::new_for_tests(&network, state)
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: Arc::new(transaction).into(),
                known_utxos: Arc::new(known_utxos),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            verification_result,
            Err(TransactionError::DuplicateTransparentSpend(
                input.outpoint().expect("Input should have an outpoint")
            ))
        );
    }
}

/// Test if signed V4 transaction with a dummy [`sprout::JoinSplit`] is accepted.
///
/// This test verifies if the transaction verifier correctly accepts a signed transaction.
#[cfg(feature = "sprout")]
#[test]
fn v4_with_signed_sprout_transfer_is_accepted() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, transaction) = test_transactions(&network)
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| transaction.sprout_groth16_joinsplits().next().is_some())
            .expect("No transaction found with Groth16 JoinSplits");

        let expected_hash = transaction.unmined_id();

        // Initialize the verifier
        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        // Test the transaction verifier
        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result.expect("unexpected error response").tx_id(),
            expected_hash
        );
    })
}

/// Test that a build without the `sprout` feature refuses a valid mainnet Sprout transfer
/// as a retryable local failure, so the block carrying it is never recorded as invalid.
#[cfg(not(feature = "sprout"))]
#[test]
fn v4_with_signed_sprout_transfer_is_retryable_without_sprout_feature() {
    use zakura_header_chain::{BodyVerificationClass, TransientBodyFailureKind};

    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, transaction) = test_transactions(&network)
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| transaction.sprout_groth16_joinsplits().next().is_some())
            .expect("No transaction found with Groth16 JoinSplits");

        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        let error = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await
            .expect_err("a build without Sprout cannot verify a JoinSplit proof");

        assert_eq!(error, TransactionError::SproutVerifierNotBuilt);
        assert_eq!(
            error.body_verification_class(),
            BodyVerificationClass::Retryable(TransientBodyFailureKind::VerifierUnavailable),
        );
        assert_eq!(error.mempool_misbehavior_score(), 0);
    })
}

/// Test if an V4 transaction with a modified [`sprout::JoinSplit`] is rejected.
///
/// This test verifies if the transaction verifier correctly rejects the transaction because of the
/// invalid JoinSplit.
#[cfg(feature = "sprout")]
#[test]
fn v4_with_modified_joinsplit_is_rejected() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        v4_with_joinsplit_is_rejected_for_modification(
            JoinSplitModification::CorruptSignature,
            TransactionError::Ed25519(ed25519::Error::InvalidSignature.to_string()),
        )
        .await;

        v4_with_joinsplit_is_rejected_for_modification(
            JoinSplitModification::CorruptProof,
            TransactionError::Groth16("proof verification failed".to_string()),
        )
        .await;

        v4_with_joinsplit_is_rejected_for_modification(
            JoinSplitModification::ZeroProof,
            TransactionError::MalformedGroth16("invalid G1".to_string()),
        )
        .await;
    })
}

#[cfg(feature = "sprout")]
async fn v4_with_joinsplit_is_rejected_for_modification(
    modification: JoinSplitModification,
    expected_error: TransactionError,
) {
    let network = Network::Mainnet;

    let (height, mut transaction) = test_transactions(&network)
        .rev()
        .filter(|(_, tx)| {
            !tx.is_coinbase() && tx.inputs().is_empty() && !tx.has_sapling_shielded_data()
        })
        .find(|(_, tx)| tx.sprout_groth16_joinsplits().next().is_some())
        .expect("There should be a tx with Groth16 JoinSplits.");

    let expected_error = Err(expected_error);

    // Modify a JoinSplit in the transaction following the given modification type.
    let tx = Arc::get_mut(&mut transaction).expect("The tx should have only one active reference.");
    match tx {
        Transaction::V4 {
            joinsplit_data: Some(ref mut joinsplit_data),
            ..
        } => modify_joinsplit_data(joinsplit_data, modification),
        _ => unreachable!("Transaction should have some JoinSplit shielded data."),
    }

    // Initialize the verifier
    let state_service =
        service_fn(|_| async { unreachable!("State service should not be called.") });
    let verifier = Verifier::new_for_tests(&network, state_service);
    let verifier = Buffer::new(verifier, 10);

    // Test the transaction verifier.
    //
    // Note that modifying the JoinSplit data invalidates the tx signatures. The signatures are
    // checked concurrently with the ZK proofs, and when a signature check finishes before the proof
    // check, the verifier reports an invalid signature instead of invalid proof. This race
    // condition happens only occasionally, so we run the verifier in a loop with a small iteration
    // threshold until it returns the correct error.
    let mut i = 1;
    let result = loop {
        let result = verifier
            .clone()
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.clone().into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await
            .map_err(|err| {
                *err.downcast()
                    .expect("error type should be TransactionError")
            });

        if result == expected_error || i >= 100 {
            break result;
        }

        i += 1;
    };

    assert_eq!(result, expected_error);
}

/// Test if V4 and V5 transactions with Sapling spends are accepted by the verifier.
///
/// Keeping both versions in one test amortizes Sapling verifying-key
/// initialization under nextest's process-per-test execution model.
#[test]
fn v4_and_v5_with_sapling_spends() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, transaction) = test_transactions(&network)
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| transaction.sapling_spends_per_anchor().next().is_some())
            .expect("No transaction found with Sapling spends");

        let expected_hash = transaction.unmined_id();

        // Initialize the verifier
        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        // Test the transaction verifier
        let result = timeout(
            test_timeout(),
            verifier.oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            }),
        )
        .await
        .expect("timeout expired");

        assert_eq!(
            result.expect("unexpected error response").tx_id(),
            expected_hash
        );

        for net in Network::iter() {
            let nu5_activation = NetworkUpgrade::Nu5.activation_height(&net);

            let tx = v5_transactions(net.block_iter())
                .filter(|tx| {
                    !tx.is_coinbase()
                        && tx.inputs().is_empty()
                        && tx.expiry_height() >= nu5_activation
                })
                .find(|tx| tx.sapling_spends_per_anchor().next().is_some())
                .expect("V5 tx with Sapling spends");

            let expected_hash = tx.unmined_id();
            let height = tx.expiry_height().expect("expiry height");

            let verifier = Verifier::new_for_tests(
                &net,
                service_fn(|_| async { unreachable!("State service should not be called") }),
            );

            assert_eq!(
                timeout(
                    test_timeout(),
                    verifier.oneshot(Request::Block {
                        transaction_id: tx.unmined_id(),
                        transaction: Arc::new(tx).into(),
                        known_utxos: Arc::new(HashMap::new()),
                        parent_utxos: Arc::new(HashMap::new()),
                        known_outpoint_hashes: Arc::new(HashSet::new()),
                        height,
                        time: DateTime::<Utc>::MAX_UTC,
                    })
                )
                .await
                .expect("timeout expired")
                .expect("unexpected error response")
                .tx_id(),
                expected_hash
            );
        }
    });
}

/// An invalid Sapling proof is reported as a typed verification error by both
/// the batch verifier and its single-verification fallback.
#[test]
fn v4_with_invalid_sapling_proof_returns_typed_error() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, mut transaction) = test_transactions(&network)
            .rev()
            .find(|(_, transaction)| {
                !transaction.is_coinbase()
                    && transaction.inputs().is_empty()
                    && transaction.sapling_spends_per_anchor().next().is_some()
            })
            .expect("test vectors include a V4 transaction with Sapling spends");

        let (valid_bundle_one, valid_bundle_two, valid_sighash) = {
            let sighasher = transaction
                .sighasher(
                    NetworkUpgrade::current(&network, height),
                    Arc::new(Vec::new()),
                    &[],
                )
                .expect("test fixture has no transparent inputs");
            let valid_bundle_one = sighasher
                .sapling_bundle()
                .expect("test fixture has Sapling shielded data");
            let valid_bundle_two = sighasher
                .sapling_bundle()
                .expect("test fixture has Sapling shielded data");
            let valid_sighash = sighasher.sighash(HashType::ALL, None);

            (valid_bundle_one, valid_bundle_two, valid_sighash)
        };
        let valid_tx_id = transaction.unmined_id();

        modify_first_sapling_spend_proof(
            Arc::get_mut(&mut transaction).expect("transaction only has one active reference"),
            SaplingProofModification::Corrupt,
        );

        let sighasher = transaction
            .sighasher(
                NetworkUpgrade::current(&network, height),
                Arc::new(Vec::new()),
                &[],
            )
            .expect("test fixture has no transparent inputs");
        let batch_bundle = sighasher
            .sapling_bundle()
            .expect("test fixture has Sapling shielded data");
        let single_bundle = sighasher
            .sapling_bundle()
            .expect("test fixture has Sapling shielded data");
        let fallback_bundle = sighasher
            .sapling_bundle()
            .expect("test fixture has Sapling shielded data");
        let synchronous_check_bundle = sighasher
            .sapling_bundle()
            .expect("test fixture has Sapling shielded data");
        let sighash = sighasher.sighash(HashType::ALL, None);
        drop(sighasher);
        let tx_id = transaction.unmined_id();

        let mut verifier = sapling_crypto::BatchValidator::default();
        assert!(
            verifier.check_bundle(synchronous_check_bundle, sighash.0),
            "the corrupted proof must pass synchronous checks and fail batch validation"
        );

        let mut batch_verifier = crate::primitives::sapling::Verifier::default();
        let batch_result = batch_verifier.call(BatchControl::Item(
            crate::primitives::sapling::Item::new(batch_bundle, sighash, tx_id),
        ));
        let flush_result = batch_verifier.call(BatchControl::Flush);
        let (batch_result, flush_result) = futures::join!(batch_result, flush_result);
        flush_result.expect("batch flush must complete");

        assert_sapling_verification_error(
            batch_result.expect_err("corrupted Sapling proof must be rejected"),
        );

        let single_result = crate::primitives::sapling::verify_single(
            crate::primitives::sapling::Item::new(single_bundle, sighash, tx_id),
        )
        .await;
        assert_sapling_verification_error(
            single_result.expect_err("corrupted Sapling proof must be rejected"),
        );

        let invalid_item = crate::primitives::sapling::Item::new(fallback_bundle, sighash, tx_id);
        let items = vec![
            crate::primitives::sapling::Item::new(valid_bundle_one, valid_sighash, valid_tx_id),
            invalid_item.clone(),
            crate::primitives::sapling::Item::new(valid_bundle_two, valid_sighash, valid_tx_id),
        ];
        let expected_results: Vec<_> = futures::future::join_all(
            items
                .iter()
                .cloned()
                .map(crate::primitives::sapling::verify_single),
        )
        .await
        .into_iter()
        .map(|result| result.is_ok())
        .collect();
        assert_eq!(
            expected_results,
            [true, false, true],
            "the fixture must contain valid neighbors around one invalid proof"
        );

        let mut verifier = Fallback::new(
            Batch::new(
                crate::primitives::sapling::Verifier::default(),
                100,
                1,
                std::time::Duration::from_secs(1000),
            ),
            service_fn(crate::primitives::sapling::verify_single),
        );
        verifier
            .ready()
            .await
            .expect("test verifier must become ready");
        let invalid_singleton = verifier.call(invalid_item);
        let mut primary = verifier.primary().clone();
        assert!(
            primary
                .try_flush()
                .expect("explicit Sapling singleton flush must not fail"),
            "explicit Sapling singleton flush must be queued"
        );
        assert!(
            timeout(test_timeout(), invalid_singleton)
                .await
                .expect("explicitly flushed Sapling singleton must complete")
                .is_err(),
            "an explicitly flushed invalid Sapling singleton must be rejected"
        );

        let mut batch_results = Vec::new();
        for item in items {
            verifier
                .ready()
                .await
                .expect("test verifier must become ready");
            batch_results.push(verifier.call(item));
        }

        assert!(
            primary
                .try_flush()
                .expect("explicit Sapling test flush must not fail"),
            "explicit Sapling test flush must be queued"
        );

        let actual_results: Vec<_> =
            timeout(test_timeout(), futures::future::join_all(batch_results))
                .await
                .expect("explicitly flushed Sapling verification must complete")
                .into_iter()
                .map(|result| result.is_ok())
                .collect();
        assert_eq!(
            actual_results, expected_results,
            "explicit Sapling batch flush plus fallback must match single verification"
        );

        let known_outpoint_hashes = Arc::new(HashSet::new());
        let _block_batch_flush =
            crate::primitives::flush::BlockFlush::register(&known_outpoint_hashes, 1);
        let transaction_id = transaction.unmined_id();
        let transaction_verifier = Verifier::new_for_tests(
            &network,
            service_fn(|_| async { unreachable!("fixture has no transparent inputs") }),
        );
        let block_transaction_result = timeout(
            test_timeout(),
            transaction_verifier.oneshot(Request::Block {
                transaction_id,
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes,
                height,
                time: DateTime::<Utc>::MAX_UTC,
            }),
        )
        .await
        .expect("block-boundary-flushed transaction verification must complete");
        assert_eq!(
            block_transaction_result,
            Err(TransactionError::SaplingVerificationFailed),
            "the block-boundary flush path must reject an invalid Sapling proof"
        );
    });
}

/// A malformed Sapling proof is reported as a typed verification error before
/// it is queued for batch validation.
#[test]
fn v4_with_malformed_sapling_proof_returns_typed_error() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, mut transaction) = test_transactions(&network)
            .rev()
            .find(|(_, transaction)| {
                !transaction.is_coinbase()
                    && transaction.inputs().is_empty()
                    && transaction.sapling_spends_per_anchor().next().is_some()
            })
            .expect("test vectors include a V4 transaction with Sapling spends");

        modify_first_sapling_spend_proof(
            Arc::get_mut(&mut transaction).expect("transaction only has one active reference"),
            SaplingProofModification::Zero,
        );

        let sighasher = transaction
            .sighasher(
                NetworkUpgrade::current(&network, height),
                Arc::new(Vec::new()),
                &[],
            )
            .expect("test fixture has no transparent inputs");
        let check_bundle = sighasher
            .sapling_bundle()
            .expect("test fixture has Sapling shielded data");
        let bundle = sighasher
            .sapling_bundle()
            .expect("test fixture has Sapling shielded data");
        let sighash = sighasher.sighash(HashType::ALL, None);

        let mut verifier = sapling_crypto::BatchValidator::default();
        assert!(
            !verifier.check_bundle(check_bundle, sighash.0),
            "the malformed proof must fail synchronous bundle checks"
        );

        let result = crate::primitives::sapling::verify_single(
            crate::primitives::sapling::Item::new(bundle, sighash, transaction.unmined_id()),
        )
        .await;
        assert_sapling_verification_error(
            result.expect_err("malformed Sapling proof must be rejected"),
        );
    });
}

fn assert_sapling_verification_error(error: crate::BoxError) {
    let error = error
        .downcast::<TransactionError>()
        .expect("Sapling verification failure must be a TransactionError");

    assert_eq!(*error, TransactionError::SaplingVerificationFailed);
}

/// Test if a V4 transaction with a duplicate Sapling spend is rejected by the verifier.
#[test]
fn v4_with_duplicate_sapling_spends() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, mut transaction) = test_transactions(&network)
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| transaction.sapling_spends_per_anchor().next().is_some())
            .expect("No transaction found with Sapling spends");

        // Duplicate one of the spends
        let duplicate_nullifier = duplicate_sapling_spend(
            Arc::get_mut(&mut transaction).expect("Transaction only has one active reference"),
        );

        // Initialize the verifier
        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        // Test the transaction verifier
        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result,
            Err(TransactionError::DuplicateSaplingNullifier(
                duplicate_nullifier
            ))
        );
    });
}

/// Test if a V4 transaction with Sapling outputs but no spends is accepted by the verifier.
///
/// With no transparent inputs and no Sapling spends, the selected transaction is funded by a
/// Sprout JoinSplit, so verifying it needs the Sprout verifier.
#[cfg(feature = "sprout")]
#[test]
fn v4_with_sapling_outputs_and_no_spends() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, transaction) = test_transactions(&network)
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| {
                transaction.sapling_spends_per_anchor().next().is_none()
                    && transaction.sapling_outputs().next().is_some()
            })
            .expect("No transaction found with Sapling outputs and no Sapling spends");

        let expected_hash = transaction.unmined_id();

        // Initialize the verifier
        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        // Test the transaction verifier
        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result.expect("unexpected error response").tx_id(),
            expected_hash
        );
    })
}

/// A transaction whose Sapling output has an invalid (off-curve) ephemeral key
/// is rejected by the verifier with `SmallOrder`.
///
/// The Sapling `cv`/`epk` not-small-order check is deferred from deserialization
/// and re-enforced in the verifier's early quick checks via
/// `Transaction::sapling_point_encodings_are_valid`. This drives the full verifier
/// end-to-end: the state service is `unreachable!` because the check fires before
/// any state lookup. It mirrors `v4_with_sapling_outputs_and_no_spends` (which
/// accepts this shape) with only the ephemeral key corrupted.
#[test]
fn sapling_output_with_invalid_ephemeral_key_is_rejected() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, mut transaction) = test_transactions(&network)
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| {
                transaction.sapling_spends_per_anchor().next().is_none()
                    && transaction.sapling_outputs().next().is_some()
            })
            .expect("a transaction with Sapling outputs and no Sapling spends");

        // Corrupt the first Sapling output's ephemeral key to an off-curve point.
        corrupt_first_sapling_output_ephemeral_key(
            Arc::get_mut(&mut transaction).expect("transaction only has one active reference"),
        );

        // The state service must not be reached: the check fires before any
        // state lookup.
        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result,
            Err(TransactionError::SmallOrder),
            "a Sapling output with an off-curve ephemeral key must be rejected with SmallOrder",
        );
    });
}

/// A transaction whose Sapling output has an invalid (off-curve) value
/// commitment is rejected by the verifier with `SmallOrder`.
///
/// Unlike the ephemeral-key regression above, this also round-trips the
/// corrupted V4 transaction through serialization. That pins the lazy V4
/// output path: the parser preserves the raw `cv` bytes, and the early
/// semantic check rejects them before any state lookup.
#[test]
fn sapling_v4_output_with_invalid_value_commitment_is_rejected_after_roundtrip() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, mut transaction) = test_transactions(&network)
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| {
                transaction.sapling_spends_per_anchor().next().is_none()
                    && transaction.sapling_outputs().next().is_some()
            })
            .expect("a V4 transaction with Sapling outputs and no Sapling spends");

        assert!(
            matches!(transaction.as_ref(), Transaction::V4 { .. }),
            "test vector must exercise the V4 output encoding"
        );

        corrupt_first_sapling_output_value_commitment(
            Arc::get_mut(&mut transaction).expect("transaction only has one active reference"),
        );

        let serialized = transaction
            .zcash_serialize_to_vec()
            .expect("corrupted V4 transaction must serialize raw Sapling cv bytes");
        let transaction = Arc::new(
            serialized
                .zcash_deserialize_into::<Transaction>()
                .expect("lazy V4 output deserialization must preserve invalid cv bytes"),
        );

        assert!(
            !transaction.sapling_point_encodings_are_valid(),
            "the deferred Sapling point check must reject the round-tripped invalid cv"
        );

        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result,
            Err(TransactionError::SmallOrder),
            "a V4 Sapling output with an off-curve cv must be rejected with SmallOrder",
        );
    });
}

/// A coinbase transaction whose Sapling output has an invalid (off-curve) value
/// commitment is rejected by the verifier with `SmallOrder`.
///
/// Converting a transaction through librustzcash no longer rejects an invalid
/// Sapling `cv`, so `check::coinbase_outputs_are_decryptable`, which converts
/// the coinbase, can no longer be relied on to reject one: a miner can encrypt
/// the output under the invalid `cv` so that it decrypts. The early semantic
/// point check still rejects the coinbase, which fails its block.
#[test]
fn sapling_coinbase_output_with_invalid_value_commitment_is_rejected() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let (height, mut transaction) = test_transactions(&network)
            .find(|(_, transaction)| {
                transaction.is_coinbase()
                    && matches!(transaction.as_ref(), Transaction::V4 { .. })
                    && transaction.sapling_outputs().next().is_some()
            })
            .expect("a V4 coinbase transaction with Sapling outputs");

        corrupt_first_sapling_output_value_commitment(
            Arc::get_mut(&mut transaction).expect("transaction only has one active reference"),
        );

        assert!(
            !transaction.sapling_point_encodings_are_valid(),
            "the deferred Sapling point check must reject the coinbase's invalid cv"
        );

        let state_service =
            service_fn(|_| async { unreachable!("State service should not be called") });
        let verifier = Verifier::new_for_tests(&network, state_service);

        let result = verifier
            .oneshot(Request::Block {
                transaction_id: transaction.unmined_id(),
                transaction: transaction.into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert_eq!(
            result,
            Err(TransactionError::SmallOrder),
            "a coinbase Sapling output with an off-curve cv must be rejected with SmallOrder",
        );
    });
}

/// Transactions whose Sapling spend has an invalid (off-curve) value
/// commitment are rejected by the verifier with `SmallOrder`.
///
/// This pins both spend encodings affected by lazy Sapling `cv` parsing:
/// V4 stores the full `Spend<PerSpendAnchor>` inline, while V5 stores the
/// `SpendPrefixInTransactionV5` fields separately. In both cases the parser
/// preserves the raw bytes and the early semantic check rejects them before
/// any state lookup.
#[test]
fn sapling_spends_with_invalid_value_commitments_are_rejected_after_roundtrip() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;

        let v4 = test_transactions(&network)
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| {
                matches!(transaction.as_ref(), Transaction::V4 { .. })
                    && transaction.sapling_spends_per_anchor().next().is_some()
            })
            .expect("a V4 transaction with Sapling spends");

        let v5 = transactions_from_blocks(network.block_iter())
            .rev()
            .filter(|(_, transaction)| {
                !transaction.is_coinbase() && transaction.inputs().is_empty()
            })
            .find(|(_, transaction)| {
                matches!(transaction.as_ref(), Transaction::V5 { .. })
                    && transaction.sapling_spends_per_anchor().next().is_some()
            })
            .expect("a V5 transaction with Sapling spends");

        for (version, height, mut transaction) in [("V4", v4.0, v4.1), ("V5", v5.0, v5.1)] {
            corrupt_first_sapling_spend_value_commitment(
                Arc::get_mut(&mut transaction).expect("transaction only has one active reference"),
            );

            let serialized = transaction
                .zcash_serialize_to_vec()
                .expect("corrupted transaction must serialize raw Sapling cv bytes");
            let transaction = Arc::new(
                serialized
                    .zcash_deserialize_into::<Transaction>()
                    .expect("lazy spend deserialization must preserve invalid cv bytes"),
            );
            assert_eq!(
                serialized,
                transaction
                    .zcash_serialize_to_vec()
                    .expect("round-tripped transaction must reserialize"),
                "lazy {version} spend cv bytes must round-trip exactly",
            );

            assert!(
                !transaction.sapling_point_encodings_are_valid(),
                "the deferred Sapling point check must reject the round-tripped {version} spend cv"
            );

            let state_service =
                service_fn(|_| async { unreachable!("State service should not be called") });
            let verifier = Verifier::new_for_tests(&network, state_service);

            let result = verifier
                .oneshot(Request::Block {
                    transaction_id: transaction.unmined_id(),
                    transaction: transaction.into(),
                    known_utxos: Arc::new(HashMap::new()),
                    parent_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    height,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await;

            assert_eq!(
                result,
                Err(TransactionError::SmallOrder),
                "a {version} Sapling spend with an off-curve cv must be rejected with SmallOrder",
            );
        }
    });
}

/// Replaces the first Sapling output's ephemeral key with an off-curve point,
/// for `sapling_output_with_invalid_ephemeral_key_is_rejected`.
fn corrupt_first_sapling_output_ephemeral_key(transaction: &mut Transaction) {
    let bad_epk = sapling::keys::EphemeralPublicKey::try_from([0xffu8; 32])
        .expect("deserialization defers point validation, so try_from stores the bytes");

    match transaction {
        Transaction::V4 {
            sapling_shielded_data: Some(shielded_data),
            ..
        } => set_first_sapling_output_ephemeral_key(&mut shielded_data.transfers, bad_epk),
        Transaction::V5 {
            sapling_shielded_data: Some(shielded_data),
            ..
        } => set_first_sapling_output_ephemeral_key(&mut shielded_data.transfers, bad_epk),
        _ => panic!("expected a V4 or V5 transaction with Sapling data"),
    }
}

/// Replaces the first Sapling output's value commitment with off-curve bytes,
/// for `sapling_v4_output_with_invalid_value_commitment_is_rejected_after_roundtrip`.
fn corrupt_first_sapling_output_value_commitment(transaction: &mut Transaction) {
    let bad_cv = [0xffu8; 32][..]
        .zcash_deserialize_into::<sapling::ValueCommitment>()
        .expect("deserialization defers point validation, so it stores the bytes");

    match transaction {
        Transaction::V4 {
            sapling_shielded_data: Some(shielded_data),
            ..
        } => set_first_sapling_output_value_commitment(&mut shielded_data.transfers, bad_cv),
        _ => panic!("expected a V4 transaction with Sapling data"),
    }
}

/// Replaces the first Sapling spend's value commitment with off-curve bytes,
/// for `sapling_spends_with_invalid_value_commitments_are_rejected_after_roundtrip`.
fn corrupt_first_sapling_spend_value_commitment(transaction: &mut Transaction) {
    let bad_cv = [0xffu8; 32][..]
        .zcash_deserialize_into::<sapling::ValueCommitment>()
        .expect("deserialization defers point validation, so it stores the bytes");

    match transaction {
        Transaction::V4 {
            sapling_shielded_data: Some(shielded_data),
            ..
        } => set_first_sapling_spend_value_commitment(&mut shielded_data.transfers, bad_cv),
        Transaction::V5 {
            sapling_shielded_data: Some(shielded_data),
            ..
        } => set_first_sapling_spend_value_commitment(&mut shielded_data.transfers, bad_cv),
        Transaction::V6 {
            sapling_shielded_data: Some(shielded_data),
            ..
        } => set_first_sapling_spend_value_commitment(&mut shielded_data.transfers, bad_cv),
        _ => panic!("expected a V4, V5, or V6 transaction with Sapling data"),
    }
}

fn set_first_sapling_output_ephemeral_key<A: sapling::AnchorVariant + Clone>(
    transfers: &mut sapling::TransferData<A>,
    ephemeral_key: sapling::keys::EphemeralPublicKey,
) {
    match transfers {
        sapling::TransferData::JustOutputs { outputs } => {
            let mut outputs_vec = outputs.as_slice().to_vec();
            outputs_vec[0].ephemeral_key = ephemeral_key;
            *outputs = AtLeastOne::from_vec(outputs_vec)
                .expect("replacing a field keeps at least one output");
        }
        sapling::TransferData::SpendsAndMaybeOutputs { maybe_outputs, .. } => {
            maybe_outputs[0].ephemeral_key = ephemeral_key;
        }
    }
}

fn set_first_sapling_output_value_commitment<A: sapling::AnchorVariant + Clone>(
    transfers: &mut sapling::TransferData<A>,
    value_commitment: sapling::ValueCommitment,
) {
    match transfers {
        sapling::TransferData::JustOutputs { outputs } => {
            let mut outputs_vec = outputs.as_slice().to_vec();
            outputs_vec[0].cv = value_commitment;
            *outputs = AtLeastOne::from_vec(outputs_vec)
                .expect("replacing a field keeps at least one output");
        }
        sapling::TransferData::SpendsAndMaybeOutputs { maybe_outputs, .. } => {
            maybe_outputs[0].cv = value_commitment;
        }
    }
}

fn set_first_sapling_spend_value_commitment<A: sapling::AnchorVariant + Clone>(
    transfers: &mut sapling::TransferData<A>,
    value_commitment: sapling::ValueCommitment,
) {
    match transfers {
        sapling::TransferData::SpendsAndMaybeOutputs { spends, .. } => {
            let mut spends_vec = spends.as_slice().to_vec();
            spends_vec[0].cv = value_commitment;
            *spends = AtLeastOne::from_vec(spends_vec)
                .expect("replacing a field keeps at least one spend");
        }
        sapling::TransferData::JustOutputs { .. } => {
            panic!("expected Sapling shielded data with spends")
        }
    }
}

#[derive(Clone, Copy)]
enum SaplingProofModification {
    /// Keep the proof well-formed while making it invalid.
    Corrupt,
    /// Make the proof malformed.
    Zero,
}

/// Modifies the first Sapling spend proof without changing the transaction's
/// structure.
fn modify_first_sapling_spend_proof(
    transaction: &mut Transaction,
    modification: SaplingProofModification,
) {
    match transaction {
        Transaction::V4 {
            sapling_shielded_data: Some(shielded_data),
            ..
        } => modify_first_sapling_spend_proof_in_transfers(
            &mut shielded_data.transfers,
            modification,
        ),
        Transaction::V5 {
            sapling_shielded_data: Some(shielded_data),
            ..
        }
        | Transaction::V6 {
            sapling_shielded_data: Some(shielded_data),
            ..
        } => modify_first_sapling_spend_proof_in_transfers(
            &mut shielded_data.transfers,
            modification,
        ),
        _ => panic!("expected a transaction with Sapling spends"),
    }
}

fn modify_first_sapling_spend_proof_in_transfers<A: sapling::AnchorVariant + Clone>(
    transfers: &mut sapling::TransferData<A>,
    modification: SaplingProofModification,
) {
    match transfers {
        sapling::TransferData::SpendsAndMaybeOutputs { spends, .. } => {
            let mut spends_vec = spends.as_slice().to_vec();
            match modification {
                SaplingProofModification::Corrupt => {
                    // A Groth16 proof has two 48-byte compressed G1 elements around a
                    // 96-byte compressed G2 element. Swapping the G1 elements keeps the
                    // proof well-formed but invalid.
                    let (first, rest) = spends_vec[0].zkproof.0.split_at_mut(48);
                    first.swap_with_slice(&mut rest[96..144]);
                }
                SaplingProofModification::Zero => spends_vec[0].zkproof.0 = [0; 192],
            }
            *spends = AtLeastOne::from_vec(spends_vec)
                .expect("replacing a proof keeps at least one spend");
        }
        sapling::TransferData::JustOutputs { .. } => {
            panic!("expected Sapling shielded data with spends")
        }
    }
}

/// Test if a V5 transaction with a duplicate Sapling spend is rejected by the verifier.
#[tokio::test]
async fn v5_with_duplicate_sapling_spends() {
    let _init_guard = zakura_test::init();

    for net in Network::iter() {
        let mut tx = v5_transactions(net.block_iter())
            .filter(|tx| !tx.is_coinbase() && tx.inputs().is_empty())
            .find(|tx| tx.sapling_spends_per_anchor().next().is_some())
            .expect("V5 tx with Sapling spends");

        let height = tx.expiry_height().expect("expiry height");

        // Duplicate one of the spends
        let duplicate_nullifier = duplicate_sapling_spend(&mut tx);

        let verifier = Verifier::new_for_tests(
            &net,
            service_fn(|_| async { unreachable!("State service should not be called") }),
        );

        assert_eq!(
            verifier
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: Arc::new(tx).into(),
                    known_utxos: Arc::new(HashMap::new()),
                    parent_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    height,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await,
            Err(TransactionError::DuplicateSaplingNullifier(
                duplicate_nullifier
            ))
        );
    }
}

/// Test if a V5 transaction with a duplicate Orchard action is rejected by the verifier.
#[tokio::test]
async fn v5_with_duplicate_orchard_action() {
    let _init_guard = zakura_test::init();

    for net in Network::iter() {
        let mut tx = v5_transactions(net.block_iter())
            .rev()
            .find(|transaction| {
                transaction.inputs().is_empty()
                    && transaction.outputs().is_empty()
                    && transaction.sapling_spends_per_anchor().next().is_none()
                    && transaction.sapling_outputs().next().is_none()
                    && transaction.joinsplit_count() == 0
            })
            .expect("V5 tx with only Orchard actions");

        let height = tx.expiry_height().expect("expiry height");

        let orchard_shielded_data = tx
            .orchard_shielded_data_mut()
            .expect("tx without transparent, Sprout, or Sapling outputs must have Orchard actions");

        // Enable spends
        orchard_shielded_data.flags = Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS;

        let duplicate_action = orchard_shielded_data.actions.first().clone();
        let duplicate_nullifier = duplicate_action.action.nullifier;

        // Duplicate the first action
        let mut actions_vec = orchard_shielded_data.actions.as_slice().to_vec();
        actions_vec.push(duplicate_action.clone());
        orchard_shielded_data.actions = AtLeastOne::from_vec(actions_vec)
            .expect("pushing one element never breaks at least one constraints");
        orchard_shielded_data.proof.0.resize(
            ::orchard::Proof::expected_proof_size(orchard_shielded_data.actions.len()),
            0,
        );

        let verifier = Verifier::new_for_tests(
            &net,
            service_fn(|_| async { unreachable!("State service should not be called") }),
        );

        assert_eq!(
            verifier
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: Arc::new(tx).into(),
                    known_utxos: Arc::new(HashMap::new()),
                    parent_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    height,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await,
            Err(TransactionError::DuplicateOrchardNullifier(
                duplicate_nullifier
            ))
        );
    }
}

/// The mempool rejects a transaction whose own shielded actions exceed a ZIP 218
/// per-block limit or the global budget, because no block can include it. The
/// check runs before any state service query, and only at or after NU7
/// activation. Ironwood has its own per-pool limit, and shares the global budget
/// with Orchard.
#[tokio::test]
async fn mempool_applies_the_zip218_limits_to_ironwood_actions() {
    let _init_guard = zakura_test::init();

    let height = Height(1);
    let network = Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu7: Some(height.0),
            ..Default::default()
        })
        .expect("activation heights are valid")
        .clear_funding_streams()
        .to_network()
        .expect("configured testnet is valid");

    let limit =
        usize::try_from(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT).expect("the limit fits in usize");
    let orchard_half = limit / 2;

    // The fake proofs fail the proof size check, which the verifier runs after
    // the shielded limits. That error shows a transaction passed the limits.
    let cases = [
        (
            0,
            limit + 1,
            Some(TransactionError::IronwoodActionsExceedBlockLimit {
                actions: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT + 1,
                limit: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
            }),
            TransactionError::IronwoodProofSize,
        ),
        (
            orchard_half,
            limit + 1 - orchard_half,
            Some(TransactionError::ShieldedCostExceedsBlockBudget {
                cost: GLOBAL_SHIELDED_BUDGET + 1,
                limit: GLOBAL_SHIELDED_BUDGET,
            }),
            TransactionError::OrchardProofSize,
        ),
        (0, limit, None, TransactionError::IronwoodProofSize),
        (
            orchard_half,
            limit - orchard_half,
            None,
            TransactionError::OrchardProofSize,
        ),
    ];

    for (orchard_actions, ironwood_actions, limit_error, proof_size_error) in cases {
        let tx = fake_v6_with_orchard_and_ironwood_actions(
            NetworkUpgrade::Nu7,
            orchard_actions,
            ironwood_actions,
        );

        let response = Verifier::new_for_tests(
            &network,
            service_fn(|_| async { unreachable!("state service should not be called") }),
        )
        .oneshot(Request::Mempool {
            transaction: Arc::unwrap_or_clone(tx).into(),
            height,
        })
        .await;

        assert_eq!(
            response,
            Err(limit_error.unwrap_or(proof_size_error)),
            "{orchard_actions} Orchard and {ironwood_actions} Ironwood actions",
        );
    }
}

/// Checks that ZIP 2003 accepts V4 transactions below NU7 and rejects them
/// from NU7.
#[test]
fn v4_deprecation_boundary() {
    let _init_guard = zakura_test::init();

    let transaction = test_transactions(&Network::Mainnet)
        .map(|(_, transaction)| transaction)
        .find(|transaction| matches!(**transaction, Transaction::V4 { .. }))
        .expect("the test vectors contain a V4 transaction");

    for network in [
        configured_network_with_nu7(Some(Height(2_000_000))),
        Network::new_default_testnet(),
        Network::Mainnet,
    ] {
        let nu7 = NetworkUpgrade::Nu7
            .activation_height(&network)
            .expect("NU7 is scheduled on configured and default networks");
        assert!(
            verify_v4_at(
                &network,
                &transaction,
                nu7.previous().expect("NU7 is above the minimum height"),
            )
            .is_ok(),
            "a V4 transaction must be valid below the NU7 activation height",
        );

        let expected = Err(TransactionError::UnsupportedByNetworkUpgrade(
            transaction.version(),
            NetworkUpgrade::Nu7,
        ));
        assert_eq!(
            verify_v4_at(&network, &transaction, nu7),
            expected,
            "a V4 transaction must be invalid at the NU7 activation height",
        );
        assert_eq!(
            verify_v4_at(
                &network,
                &transaction,
                nu7.next().expect("NU7 is below the maximum height"),
            ),
            expected,
            "a V4 transaction must be invalid after the NU7 activation height",
        );
    }

    let network = configured_network_with_nu7(None);
    assert_eq!(NetworkUpgrade::Nu7.activation_height(&network), None);
    assert!(!NetworkUpgrade::is_nu7_active(&network, Height::MAX));
    assert!(
        verify_v4_at(&network, &transaction, Height::MAX).is_ok(),
        "a network without an exact NU7 activation must keep accepting V4",
    );
}

/// Returns a configured network whose latest upgrade is NU6.3 unless `nu7`
/// supplies an exact NU7 activation height.
fn configured_network_with_nu7(nu7: Option<Height>) -> Network {
    Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            before_overwinter: Some(1),
            overwinter: Some(2),
            sapling: Some(3),
            blossom: Some(4),
            heartwood: Some(5),
            canopy: Some(6),
            nu5: Some(7),
            nu6: Some(8),
            nu6_1: Some(9),
            nu6_2: Some(10),
            nu6_3: Some(11),
            nu7: nu7.map(|height| height.0),
            nu8: None,
            #[cfg(zcash_unstable = "zfuture")]
            zfuture: None,
        })
        .expect("activation heights are ordered")
        .clear_funding_streams()
        .to_network()
        .expect("the configured network parameters are valid")
}

/// A [`Verifier`] with concrete service types for calling its associated
/// network-upgrade check in tests.
type TestVerifier = Verifier<
    MockService<zakura_state::Request, zakura_state::Response, PanicAssertion>,
    MockService<mempool::Request, mempool::Response, PanicAssertion>,
>;

/// Runs the V4 network-upgrade check at `height` on `network`.
fn verify_v4_at(
    network: &Network,
    transaction: &Transaction,
    height: Height,
) -> Result<(), TransactionError> {
    TestVerifier::verify_v4_transaction_network_upgrade(
        transaction,
        network,
        height,
        NetworkUpgrade::current(network, height),
    )
}

/// Checks the activation boundary of the temporary Orchard-disabling soft fork:
/// it is inactive below the configured height and active at and above it, can be
/// disabled entirely, and Mainnet uses its fixed activation height.
#[test]
fn orchard_disabling_soft_fork_activation_boundary() {
    let _init_guard = zakura_test::init();

    let soft_fork_height = Height(2_000_000);

    // A Testnet with the soft fork configured to activate at `soft_fork_height`.
    let network = Parameters::build()
        .with_temporary_orchard_disabling_soft_fork_height(soft_fork_height)
        .to_network()
        .expect("failed to build configured network");

    assert!(
        !network.temporary_orchard_disabling_soft_fork_active(Height(1_999_999)),
        "soft fork must be inactive below the configured height",
    );
    assert!(
        network.temporary_orchard_disabling_soft_fork_active(soft_fork_height),
        "soft fork must be active at the configured height",
    );
    assert!(
        network.temporary_orchard_disabling_soft_fork_active(Height(2_000_001)),
        "soft fork must be active above the configured height",
    );

    // A Testnet with the soft fork disabled is never active.
    let disabled = Parameters::build()
        .disable_temporary_orchard_disabling_soft_fork()
        .to_network()
        .expect("failed to build configured network");

    assert!(
        !disabled.temporary_orchard_disabling_soft_fork_active(Height(4_042_000)),
        "a disabled soft fork must never be active",
    );

    // Mainnet uses a fixed activation height (3_363_426).
    assert!(
        !Network::Mainnet.temporary_orchard_disabling_soft_fork_active(Height(3_363_425)),
        "Mainnet soft fork must be inactive below its fixed height",
    );
    assert!(
        Network::Mainnet.temporary_orchard_disabling_soft_fork_active(Height(3_363_426)),
        "Mainnet soft fork must be active at its fixed height",
    );
}

/// The temporary Orchard-disabling soft fork must reject transactions that
/// contain Orchard actions once it is active, in both block and mempool
/// verification contexts.
#[tokio::test]
async fn orchard_disabling_soft_fork_rejects_orchard_actions_in_blocks_and_mempool() {
    let _init_guard = zakura_test::init();

    // Find a V5 transaction whose only shielded data is Orchard, so it both
    // contains Orchard actions and can pass `has_inputs_and_outputs` once the
    // Orchard flags are set below.
    let default_testnet = Network::new_default_testnet();
    let mut tx = v5_transactions(default_testnet.block_iter())
        .rev()
        .find(|transaction| {
            transaction.inputs().is_empty()
                && transaction.outputs().is_empty()
                && transaction.sapling_spends_per_anchor().next().is_none()
                && transaction.sapling_outputs().next().is_none()
                && transaction.joinsplit_count() == 0
        })
        .expect("V5 tx with only Orchard actions");

    // Enable spends and outputs so the transaction passes `has_inputs_and_outputs`
    // and `has_enough_orchard_flags`, reaching the soft-fork check.
    tx.orchard_shielded_data_mut()
        .expect("tx without transparent, Sprout, or Sapling data must have Orchard actions")
        .flags = Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS;

    // Verify at the transaction's own expiry height, where its NU5 consensus
    // branch id is valid on the default Testnet activation schedule.
    let height = tx.expiry_height().expect("V5 tx has an expiry height");

    // Configure a Testnet identical to the default public Testnet except that the
    // Orchard-disabling soft fork activates at `height`, so it is active for this
    // transaction.
    let network = Parameters::build()
        .with_temporary_orchard_disabling_soft_fork_height(height)
        .to_network()
        .expect("failed to build configured network");

    assert!(
        network.temporary_orchard_disabling_soft_fork_active(height),
        "soft fork must be active at the transaction's height",
    );

    let expected = Err(TransactionError::Other(
        "transaction has Orchard actions (temporarily disabled)".into(),
    ));

    // The soft-fork check runs before any state-service query, so the state
    // service must never be called.
    let block_response = Verifier::new_for_tests(
        &network,
        service_fn(|_| async { unreachable!("state service should not be called") }),
    )
    .oneshot(Request::Block {
        transaction_id: tx.unmined_id(),
        transaction: Arc::new(tx.clone()).into(),
        known_utxos: Arc::new(HashMap::new()),
        parent_utxos: Arc::new(HashMap::new()),
        known_outpoint_hashes: Arc::new(HashSet::new()),
        height,
        time: DateTime::<Utc>::MAX_UTC,
    })
    .await;

    assert_eq!(
        block_response, expected,
        "block verification must reject a transaction with Orchard actions after the soft fork",
    );

    let mempool_response = Verifier::new_for_tests(
        &network,
        service_fn(|_| async { unreachable!("state service should not be called") }),
    )
    .oneshot(Request::Mempool {
        transaction: tx.into(),
        height,
    })
    .await;

    assert_eq!(
        mempool_response, expected,
        "mempool verification must reject a transaction with Orchard actions after the soft fork",
    );
}

/// Negative control mirroring the zcashd test: a transaction without Orchard
/// actions is unaffected by the soft fork and is still accepted while it is
/// active.
#[tokio::test]
async fn orchard_disabling_soft_fork_accepts_non_orchard_transactions() {
    let _init_guard = zakura_test::init();

    // A Testnet with the Orchard-disabling soft fork active from height 1.
    let network = Parameters::build()
        .with_temporary_orchard_disabling_soft_fork_height(Height(1))
        .to_network()
        .expect("failed to build configured network");

    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();

    let canopy_activation_height = NetworkUpgrade::Canopy
        .activation_height(&network)
        .expect("Canopy activation height is specified");

    let transaction_block_height =
        (canopy_activation_height + 10).expect("transaction block height is too large");
    let fake_source_fund_height =
        (transaction_block_height - 1).expect("fake source fund block height is too small");

    assert!(
        network.temporary_orchard_disabling_soft_fork_active(transaction_block_height),
        "soft fork must be active at the transaction's height",
    );

    // A transparent transfer has no Orchard actions, so the soft fork must not
    // affect it. The input must exceed the output by enough to pay the ZIP-317
    // conventional fee, so the transaction is otherwise valid.
    let (input, output, known_utxos) = mock_transparent_transfer(
        fake_source_fund_height,
        true,
        0,
        Amount::try_from(10001).expect("valid amount"),
    );

    let transaction = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::Height(block::Height(0)),
        expiry_height: (transaction_block_height + 1).expect("expiry height is too large"),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let input_outpoint = match transaction.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    let verifier = Verifier::new_for_tests(&network, state.clone());

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let response = verifier
        .oneshot(Request::Mempool {
            transaction: transaction.into(),
            height: transaction_block_height,
        })
        .await;

    assert!(
        response.is_ok(),
        "non-Orchard transaction must be accepted while the soft fork is active, got: {response:?}",
    );
}

/// Mirrors the zcashd boundary test: the soft fork must accept an Orchard
/// transaction one block below its activation height but reject the same
/// transaction at the activation height.
///
/// Runs on the shared runtime because it verifies a real Orchard bundle, so it can be the test
/// that first forces the global Halo2 verifier and spawns its batch worker. A per-test runtime
/// takes that worker down when the test ends, and every later test reaching the same global then
/// sees the cancelled worker as a verification error rather than a verdict.
#[test]
fn orchard_disabling_soft_fork_accepts_orchard_actions_below_activation_height() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        // Use an unmodified Orchard-only V5 transaction from the test vectors so its
        // proofs remain valid for the acceptance path.
        let default_testnet = Network::new_default_testnet();
        let tx = v5_transactions(default_testnet.block_iter())
            .rev()
            .find(|transaction| {
                transaction.inputs().is_empty()
                    && transaction.outputs().is_empty()
                    && transaction.sapling_spends_per_anchor().next().is_none()
                    && transaction.sapling_outputs().next().is_none()
                    && transaction.joinsplit_count() == 0
            })
            .expect("V5 tx with only Orchard actions");

        assert!(
            tx.orchard_shielded_data().is_some(),
            "test transaction must contain Orchard actions",
        );

        let height = tx.expiry_height().expect("V5 tx has an expiry height");

        // The soft fork activates one block above the transaction's height, so it is
        // inactive for this transaction and verification proceeds normally.
        let accepting_network = Parameters::build()
            .with_temporary_orchard_disabling_soft_fork_height(
                (height + 1).expect("height is too large"),
            )
            .to_network()
            .expect("failed to build configured network");

        assert!(
            !accepting_network.temporary_orchard_disabling_soft_fork_active(height),
            "soft fork must be inactive below its activation height",
        );

        // The only state request for an Orchard-only transaction verified as part of
        // a block is the nullifier and anchor check.
        let mut state: MockService<zakura_state::Request, zakura_state::Response, _, _> =
            MockService::build().for_prop_tests();
        let accept_verifier = Verifier::new_for_tests(&accepting_network, state.clone());

        tokio::spawn(async move {
            state
                .expect_request_that(|req| {
                    matches!(
                        req,
                        zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                    )
                })
                .await
                .expect("verifier should call mock state service with correct request")
                .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
        });

        let accept_response = accept_verifier
            .oneshot(Request::Block {
                transaction_id: tx.unmined_id(),
                transaction: Arc::new(tx.clone()).into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::new(HashMap::new()),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;

        assert!(
            accept_response.is_ok(),
            "Orchard transaction must be accepted below the soft fork height, got: {accept_response:?}",
        );

        // At the activation height the same transaction is rejected. The soft-fork
        // check runs before any state query, so the state service is never called.
        let rejecting_network = Parameters::build()
            .with_temporary_orchard_disabling_soft_fork_height(height)
            .to_network()
            .expect("failed to build configured network");

        let reject_response = Verifier::new_for_tests(
            &rejecting_network,
            service_fn(|_| async { unreachable!("state service should not be called") }),
        )
        .oneshot(Request::Block {
            transaction_id: tx.unmined_id(),
            transaction: Arc::new(tx).into(),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await;

        assert_eq!(
            reject_response,
            Err(TransactionError::Other(
                "transaction has Orchard actions (temporarily disabled)".into()
            )),
            "Orchard transaction must be rejected at the soft fork height",
        );
    });
}

/// Checks that public-network branch-ID admission switches exactly at NU6.3 activation.
#[test]
fn public_nu6_3_consensus_branch_id_boundary() {
    let mut tx = Transaction::V5 {
        inputs: Vec::new(),
        outputs: Vec::new(),
        lock_time: LockTime::unlocked(),
        expiry_height: Height::MAX_EXPIRY_HEIGHT,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        network_upgrade: NetworkUpgrade::Nu6_2,
    };

    for network in Network::iter() {
        let activation_height = NetworkUpgrade::Nu6_3
            .activation_height(&network)
            .expect("NU6.3 is scheduled on both public networks");
        let previous_height = (activation_height - 1).expect("NU6.3 is not genesis");

        assert_eq!(
            check::consensus_branch_id(&tx, previous_height, &network),
            Ok(()),
        );
        assert_eq!(
            check::consensus_branch_id(&tx, activation_height, &network),
            Err(TransactionError::WrongConsensusBranchId),
        );
        assert!(super::is_nu6_3_branch_id_misbehavior_grace_period(
            &tx,
            (activation_height + 39).expect("NU6.3 grace period should fit in a height"),
            &network,
        ));
        assert!(!super::is_nu6_3_branch_id_misbehavior_grace_period(
            &tx,
            (activation_height + 40).expect("NU6.3 grace period should fit in a height"),
            &network,
        ));
        assert_eq!(
            TransactionError::WrongConsensusBranchIdNu6_3GracePeriod.mempool_misbehavior_score(),
            0,
        );

        tx.update_network_upgrade(NetworkUpgrade::Nu6_1)
            .expect("V5 transactions support the NU6.1 branch ID");
        assert_eq!(
            check::consensus_branch_id(&tx, activation_height, &network),
            Err(TransactionError::WrongConsensusBranchId),
        );
        assert_eq!(
            TransactionError::WrongConsensusBranchId.mempool_misbehavior_score(),
            100,
        );

        tx.update_network_upgrade(NetworkUpgrade::Nu6_3)
            .expect("V5 transactions support the NU6.3 branch ID");

        assert_eq!(
            check::consensus_branch_id(&tx, previous_height, &network),
            Err(TransactionError::WrongConsensusBranchId),
        );
        assert_eq!(
            check::consensus_branch_id(&tx, activation_height, &network),
            Ok(()),
        );

        tx.update_network_upgrade(NetworkUpgrade::Nu6_2)
            .expect("V5 transactions support the NU6.2 branch ID");
    }
}

/// Checks that the tx verifier handles consensus branch ids in V5 txs correctly.
#[tokio::test]
async fn v5_consensus_branch_ids() {
    let mut state = MockService::build().for_unit_tests();

    let (input, output, known_utxos) = mock_transparent_transfer(
        Height(1),
        true,
        0,
        Amount::try_from(10001).expect("valid amount"),
    );

    let known_utxos = Arc::new(known_utxos);

    // NU5 is the first network upgrade that supports V5 txs.
    let mut network_upgrade = NetworkUpgrade::Nu5;

    let mut tx = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height: Height::MAX_EXPIRY_HEIGHT,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        network_upgrade,
    };

    let outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    for network in Network::iter() {
        let verifier = Buffer::new(Verifier::new_for_tests(&network, state.clone()), 10);

        while let Some(next_nu) = network_upgrade.next_upgrade() {
            // Check an outdated network upgrade.
            let Some(height) = next_nu.activation_height(&network) else {
                tracing::warn!(?next_nu, "missing activation height",);
                // Shift the network upgrade for the next loop iteration.
                network_upgrade = next_nu;
                continue;
            };

            let block_req = verifier
                .clone()
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: Arc::new(tx.clone()).into(),
                    known_utxos: known_utxos.clone(),
                    parent_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    // The consensus branch ID of the tx is outdated for this height.
                    height,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .map_err(|err| *err.downcast().expect("`TransactionError` type"));

            let mempool_req = verifier
                .clone()
                .oneshot(Request::Mempool {
                    transaction: tx.clone().into(),
                    // The consensus branch ID of the tx is outdated for this height.
                    height,
                })
                .map_err(|err| *err.downcast().expect("`TransactionError` type"));

            let (block_rsp, mempool_rsp) = futures::join!(block_req, mempool_req);

            assert_eq!(block_rsp, Err(TransactionError::WrongConsensusBranchId));
            let mempool_expected_error =
                if network_upgrade == NetworkUpgrade::Nu6_2 && next_nu == NetworkUpgrade::Nu6_3 {
                    TransactionError::WrongConsensusBranchIdNu6_3GracePeriod
                } else {
                    TransactionError::WrongConsensusBranchId
                };
            assert_eq!(mempool_rsp, Err(mempool_expected_error));

            if network_upgrade == NetworkUpgrade::Nu6_2 && next_nu == NetworkUpgrade::Nu6_3 {
                let grace_period_last_height =
                    (height + 39).expect("NU6.3 grace period should fit in a height");
                let grace_period_response = verifier
                    .clone()
                    .oneshot(Request::Mempool {
                        transaction: tx.clone().into(),
                        height: grace_period_last_height,
                    })
                    .map_err(|err| *err.downcast().expect("`TransactionError` type"))
                    .await;
                assert_eq!(
                    grace_period_response,
                    Err(TransactionError::WrongConsensusBranchIdNu6_3GracePeriod),
                );

                let grace_period_end_height =
                    (height + 40).expect("NU6.3 grace period should fit in a height");
                let grace_period_end_response = verifier
                    .clone()
                    .oneshot(Request::Mempool {
                        transaction: tx.clone().into(),
                        height: grace_period_end_height,
                    })
                    .map_err(|err| *err.downcast().expect("`TransactionError` type"))
                    .await;
                assert_eq!(
                    grace_period_end_response,
                    Err(TransactionError::WrongConsensusBranchId),
                );
            }

            // Check the currently supported network upgrade.
            let height = network_upgrade.activation_height(&network).expect("height");

            let block_req = verifier
                .clone()
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: Arc::new(tx.clone()).into(),
                    known_utxos: known_utxos.clone(),
                    parent_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    // The consensus branch ID of the tx is supported by this height.
                    height,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .map_ok(|rsp| rsp.tx_id())
                .map_err(|e| format!("{e}"));

            let mempool_req = verifier
                .clone()
                .oneshot(Request::Mempool {
                    transaction: tx.clone().into(),
                    // The consensus branch ID of the tx is supported by this height.
                    height,
                })
                .map_ok(|rsp| rsp.tx_id())
                .map_err(|e| format!("{e}"));

            let state_req = async {
                state
                    .expect_request(zakura_state::Request::UnspentBestChainUtxo(outpoint))
                    .map(|r| {
                        r.respond(zakura_state::Response::UnspentBestChainUtxo(
                            known_utxos.get(&outpoint).map(|utxo| utxo.utxo.clone()),
                        ))
                    })
                    .await;

                state
                    .expect_request_that(|req| {
                        matches!(
                            req,
                            zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                        )
                    })
                    .map(|r| {
                        r.respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors)
                    })
                    .await;
            };

            let (block_rsp, mempool_rsp, _) = futures::join!(block_req, mempool_req, state_req);
            let txid = tx.unmined_id();

            assert_eq!(block_rsp, Ok(txid));
            assert_eq!(mempool_rsp, Ok(txid));

            // Check a network upgrade that Zebra doesn't support yet.
            tx.update_network_upgrade(next_nu)
                .expect("V5 txs support updating NUs");

            let height = network_upgrade.activation_height(&network).expect("height");

            let block_req = verifier
                .clone()
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: Arc::new(tx.clone()).into(),
                    known_utxos: known_utxos.clone(),
                    parent_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    // The consensus branch ID of the tx is not supported by this height.
                    height,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .map_err(|err| *err.downcast().expect("`TransactionError` type"));

            let mempool_req = verifier
                .clone()
                .oneshot(Request::Mempool {
                    transaction: tx.clone().into(),
                    // The consensus branch ID of the tx is not supported by this height.
                    height,
                })
                .map_err(|err| *err.downcast().expect("`TransactionError` type"));

            let (block_rsp, mempool_rsp) = futures::join!(block_req, mempool_req);

            assert_eq!(block_rsp, Err(TransactionError::WrongConsensusBranchId));
            assert_eq!(mempool_rsp, Err(TransactionError::WrongConsensusBranchId));

            // Shift the network upgrade for the next loop iteration.
            network_upgrade = next_nu;
        }
    }
}

// Utility functions

/// Create a mock transparent transfer to be included in a transaction.
///
/// First, this creates a fake unspent transaction output from a fake transaction included in the
/// specified `previous_utxo_height` block height. This fake [`Utxo`] also contains a simple script
/// that can either accept or reject any spend attempt, depending on if `script_should_succeed` is
/// `true` or `false`. Since the `tx_index_in_block` is irrelevant for blocks that have already
/// been verified, it is set to `1`.
///
/// Then, a [`transparent::Input::PrevOut`] is created that attempts to spend the previously created fake
/// UTXO to a new [`transparent::Output`].
///
/// Finally, the initial fake UTXO is placed in a `known_utxos` [`HashMap`] so that it can be
/// retrieved during verification.
///
/// The function then returns the generated transparent input and output, as well as the
/// `known_utxos` map.
///
/// Note: `known_utxos` is only intended to be used for UTXOs within the same block,
/// so future verification changes might break this mocking function.
fn mock_transparent_transfer(
    previous_utxo_height: block::Height,
    script_should_succeed: bool,
    outpoint_index: u32,
    previous_output_value: Amount<NonNegative>,
) -> (
    transparent::Input,
    transparent::Output,
    HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
) {
    // Standard, signature-free P2SH inputs that either pass or fail in the script interpreter.
    // Both variants pass the mempool `AreInputsStandard` gate.
    const OP_FALSE: u8 = 0x00;
    const OP_TRUE: u8 = 0x51;
    let accepting_unlock_script = transparent::Script::new(&[0x01, OP_TRUE]);
    let rejecting_unlock_script = transparent::Script::new(&[0x01, OP_FALSE]);

    // `scriptPubKey`: OP_HASH160 <HASH160(redeem script)> OP_EQUAL.
    let mut p2sh_lock_bytes = vec![0xa9, 0x14];
    p2sh_lock_bytes.extend_from_slice(&[
        0xda, 0x17, 0x45, 0xe9, 0xb5, 0x49, 0xbd, 0x0b, 0xfa, 0x1a, 0x56, 0x99, 0x71, 0xc7, 0x7e,
        0xba, 0x30, 0xcd, 0x5a, 0x4b,
    ]);
    p2sh_lock_bytes.push(0x87);
    let accepting_lock_script = transparent::Script::new(&p2sh_lock_bytes);

    let mut p2sh_lock_bytes = vec![0xa9, 0x14];
    p2sh_lock_bytes.extend_from_slice(&[
        0x9f, 0x7f, 0xd0, 0x96, 0xd3, 0x7e, 0xd2, 0xc0, 0xe3, 0xf7, 0xf0, 0xcf, 0xc9, 0x24, 0xbe,
        0xef, 0x4f, 0xfc, 0xeb, 0x68,
    ]);
    p2sh_lock_bytes.push(0x87);
    let rejecting_lock_script = transparent::Script::new(&p2sh_lock_bytes);

    // Mock an unspent transaction output
    let previous_outpoint = transparent::OutPoint {
        hash: Hash([1u8; 32]),
        index: outpoint_index,
    };

    let (lock_script, unlock_script) = if script_should_succeed {
        (accepting_lock_script, accepting_unlock_script)
    } else {
        (rejecting_lock_script, rejecting_unlock_script)
    };

    let previous_output = transparent::Output {
        value: previous_output_value,
        lock_script,
    };

    let previous_utxo = transparent::OrderedUtxo::new(previous_output, previous_utxo_height, 1);

    // Use the `previous_outpoint` as input
    let input = transparent::Input::PrevOut {
        outpoint: previous_outpoint,
        unlock_script,
        sequence: 0,
    };

    // The output resulting from the transfer
    // Using the rejecting script pretends the amount is burned because it can't be spent again
    let output = transparent::Output {
        value: Amount::try_from(1).expect("1 is an invalid amount"),
        lock_script: transparent::Script::new(&[OP_FALSE]),
    };

    // Cache the source of the fund so that it can be used during verification
    let mut known_utxos = HashMap::new();
    known_utxos.insert(previous_outpoint, previous_utxo);

    (input, output, known_utxos)
}

/// Create a mock coinbase input with a transparent output.
///
/// Create a [`transparent::Input::Coinbase`] at `coinbase_height`.
/// Then create UTXO with a [`transparent::Output`] spending some coinbase funds.
///
/// Returns the generated coinbase input and transparent output.
fn mock_coinbase_transparent_output(
    coinbase_height: block::Height,
) -> (transparent::Input, transparent::Output) {
    // A script with a single opcode that rejects the transaction (OP_FALSE)
    let rejecting_script = transparent::Script::new(&[0]);

    let input = transparent::Input::Coinbase {
        height: coinbase_height,
        data: vec![],
        sequence: u32::MAX,
    };

    // The output resulting from the transfer
    // Using the rejecting script pretends the amount is burned because it can't be spent again
    let output = transparent::Output {
        value: Amount::try_from(1).expect("1 is an invalid amount"),
        lock_script: rejecting_script,
    };

    (input, output)
}

/// Create a mock [`sprout::JoinSplit`] and include it in a [`transaction::JoinSplitData`].
///
/// This creates a dummy join split. By itself it is invalid, but it is useful for including in a
/// transaction to check the rules that run before any proof or signature is verified. Its
/// `joinSplitPubKey` and `joinSplitSig` are zero bytes.
fn mock_sprout_join_split_data() -> JoinSplitData<Groth16Proof> {
    // Prepare dummy inputs for the join split
    let zero_amount = 0_i32
        .try_into()
        .expect("Invalid JoinSplit transparent input");
    let anchor = sprout::tree::Root::default();
    let first_nullifier = sprout::note::Nullifier([0u8; 32].into());
    let second_nullifier = sprout::note::Nullifier([1u8; 32].into());
    let commitment = sprout::commitment::NoteCommitment::from([0u8; 32]);
    let ephemeral_key = sprout::keys::EphemeralPublicKey::from([0u8; 32]);
    let random_seed = sprout::RandomSeed::from([0u8; 32]);
    let mac = sprout::note::Mac::zcash_deserialize(&[0u8; 32][..])
        .expect("Failure to deserialize dummy MAC");
    let zkproof = Groth16Proof([0u8; 192]);
    let encrypted_note = sprout::note::EncryptedNote([0u8; 601]);

    // Create an dummy join split
    let joinsplit = sprout::JoinSplit {
        vpub_old: zero_amount,
        vpub_new: zero_amount,
        anchor,
        nullifiers: [first_nullifier, second_nullifier],
        commitments: [commitment; 2],
        ephemeral_key,
        random_seed,
        vmacs: [mac.clone(), mac],
        zkproof,
        enc_ciphertexts: [encrypted_note; 2],
    };

    // Populate join split data with the dummy join split.
    JoinSplitData {
        first: joinsplit,
        rest: vec![],
        pub_key: [0u8; 32].into(),
        sig: [0u8; 64].into(),
    }
}

/// A type of JoinSplit modification to test.
#[cfg(feature = "sprout")]
#[derive(Clone, Copy)]
enum JoinSplitModification {
    // Corrupt a signature, making it invalid.
    CorruptSignature,
    // Corrupt a proof, making it invalid, but still well-formed.
    CorruptProof,
    // Make a proof all-zeroes, making it malformed.
    ZeroProof,
}

/// Modify a [`JoinSplitData`] following the given modification type.
#[cfg(feature = "sprout")]
fn modify_joinsplit_data(
    joinsplit_data: &mut JoinSplitData<Groth16Proof>,
    modification: JoinSplitModification,
) {
    match modification {
        JoinSplitModification::CorruptSignature => {
            let mut sig_bytes: [u8; 64] = joinsplit_data.sig.into();
            // Flip a bit from an arbitrary byte of the signature.
            sig_bytes[10] ^= 0x01;
            joinsplit_data.sig = sig_bytes.into();
        }
        JoinSplitModification::CorruptProof => {
            let joinsplit = joinsplit_data
                .joinsplits_mut()
                .next()
                .expect("must have a JoinSplit");
            {
                // A proof is composed of three field elements, the first and last having 48 bytes.
                // (The middle one has 96 bytes.) To corrupt the proof without making it malformed,
                // simply swap those first and last elements.
                let (first, rest) = joinsplit.zkproof.0.split_at_mut(48);
                first.swap_with_slice(&mut rest[96..144]);
            }
        }
        JoinSplitModification::ZeroProof => {
            let joinsplit = joinsplit_data
                .joinsplits_mut()
                .next()
                .expect("must have a JoinSplit");
            joinsplit.zkproof.0 = [0; 192];
        }
    }
}

/// Duplicate a Sapling spend inside a `transaction`.
///
/// Returns the nullifier of the duplicate spend.
///
/// # Panics
///
/// Will panic if the `transaction` does not have Sapling spends.
fn duplicate_sapling_spend(transaction: &mut Transaction) -> sapling::Nullifier {
    match transaction {
        Transaction::V4 {
            sapling_shielded_data: Some(ref mut shielded_data),
            ..
        } => duplicate_sapling_spend_in_shielded_data(shielded_data),
        Transaction::V5 {
            sapling_shielded_data: Some(ref mut shielded_data),
            ..
        } => duplicate_sapling_spend_in_shielded_data(shielded_data),
        _ => unreachable!("Transaction has no Sapling shielded data"),
    }
}

/// Duplicates the first spend of the `shielded_data`.
///
/// Returns the nullifier of the duplicate spend.
///
/// # Panics
///
/// Will panic if `shielded_data` has no spends.
fn duplicate_sapling_spend_in_shielded_data<A: sapling::AnchorVariant + Clone>(
    shielded_data: &mut sapling::ShieldedData<A>,
) -> sapling::Nullifier {
    match shielded_data.transfers {
        sapling::TransferData::SpendsAndMaybeOutputs { ref mut spends, .. } => {
            let duplicate_spend = spends.first().clone();
            let duplicate_nullifier = duplicate_spend.nullifier;

            let mut spends_vec = spends.as_slice().to_vec();
            spends_vec.push(duplicate_spend);
            *spends = AtLeastOne::from_vec(spends_vec)
                .expect("pushing one element never breaks at least one constraints");

            duplicate_nullifier
        }
        sapling::TransferData::JustOutputs { .. } => {
            unreachable!("Sapling shielded data has no spends")
        }
    }
}

#[test]
fn add_to_sprout_pool_after_nu() {
    let _init_guard = zakura_test::init();

    // get a block that we know it haves a transaction with `vpub_old` field greater than 0.
    let block: Arc<_> = zakura_chain::block::Block::zcash_deserialize(
        &zakura_test::vectors::BLOCK_MAINNET_419199_BYTES[..],
    )
    .unwrap()
    .into();

    // create a block height at canopy activation.
    let network = Network::Mainnet;
    let block_height = NetworkUpgrade::Canopy.activation_height(&network).unwrap();

    // create a zero amount.
    let zero = Amount::<NonNegative>::try_from(0).expect("an amount of 0 is always valid");

    // the coinbase transaction should pass the check.
    assert_eq!(
        check::disabled_add_to_sprout_pool(&block.transactions[0], block_height, &network),
        Ok(())
    );

    // the 2nd transaction has no joinsplits, should pass the check.
    assert_eq!(block.transactions[1].joinsplit_count(), 0);
    assert_eq!(
        check::disabled_add_to_sprout_pool(&block.transactions[1], block_height, &network),
        Ok(())
    );

    // the 5th transaction has joinsplits and the `vpub_old` cumulative is greater than 0,
    // should fail the check.
    assert!(block.transactions[4].joinsplit_count() > 0);
    let vpub_old: Amount<NonNegative> = block.transactions[4]
        .output_values_to_sprout()
        .fold(zero, |acc, &x| (acc + x).unwrap());
    assert!(vpub_old > zero);

    assert_eq!(
        check::disabled_add_to_sprout_pool(&block.transactions[3], block_height, &network),
        Err(TransactionError::DisabledAddToSproutPool)
    );

    // the 8th transaction has joinsplits and the `vpub_old` cumulative is 0,
    // should pass the check.
    assert!(block.transactions[7].joinsplit_count() > 0);
    let vpub_old: Amount<NonNegative> = block.transactions[7]
        .output_values_to_sprout()
        .fold(zero, |acc, &x| (acc + x).unwrap());
    assert_eq!(vpub_old, zero);

    assert_eq!(
        check::disabled_add_to_sprout_pool(&block.transactions[7], block_height, &network),
        Ok(())
    );
}

#[test]
fn add_to_orchard_pool_after_nu6_3() {
    let _init_guard = zakura_test::init();

    const ADD_TO_ORCHARD_POOL: i64 = -1;
    const ORCHARD_POOL_UNCHANGED: i64 = 0;
    const REMOVE_FROM_ORCHARD_POOL: i64 = 1;

    let nu6_3_height = Height(10);
    let network = Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu6_3: Some(nu6_3_height.0),
            ..Default::default()
        })
        .expect("failed to set NU6.3 activation height")
        .clear_funding_streams()
        .to_network()
        .expect("failed to build configured network");

    let mut tx = v5_transactions(Network::new_default_testnet().block_iter())
        .find(|tx| tx.orchard_shielded_data().is_some())
        .expect("test vectors include a transaction with Orchard shielded data");

    let orchard_amount =
        |amount| Amount::<NegativeAllowed>::try_from(amount).expect("valid test amount");

    *tx.orchard_value_balance_mut()
        .expect("transaction has Orchard shielded data") = orchard_amount(ADD_TO_ORCHARD_POOL);

    assert_eq!(
        check::disabled_add_to_orchard_pool(
            &tx,
            (nu6_3_height - 1).expect("NU6.3 is not genesis"),
            &network,
        ),
        Ok(()),
        "transparent -> Orchard is allowed before NU6.3"
    );

    assert_eq!(
        check::disabled_add_to_orchard_pool(&tx, nu6_3_height, &Network::Mainnet),
        Ok(()),
        "transparent -> Orchard is allowed if NU6.3 is unscheduled"
    );

    assert_eq!(
        check::disabled_add_to_orchard_pool(&tx, nu6_3_height, &network),
        Err(TransactionError::DisabledAddToOrchardPool),
        "transparent -> Orchard is rejected after NU6.3"
    );

    *tx.orchard_value_balance_mut()
        .expect("transaction has Orchard shielded data") = orchard_amount(REMOVE_FROM_ORCHARD_POOL);

    assert_eq!(
        check::disabled_add_to_orchard_pool(&tx, nu6_3_height, &network),
        Ok(()),
        "Orchard -> transparent is still allowed after NU6.3"
    );

    *tx.orchard_value_balance_mut()
        .expect("transaction has Orchard shielded data") = orchard_amount(ORCHARD_POOL_UNCHANGED);

    assert_eq!(
        check::disabled_add_to_orchard_pool(&tx, nu6_3_height, &network),
        Ok(()),
        "zero-balance Orchard spends and outputs are still allowed after NU6.3"
    );
}

#[test]
fn coinbase_orchard_bundle_after_nu6_3() {
    let _init_guard = zakura_test::init();

    let nu6_3_height = Height(10);
    let network = Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu6_3: Some(nu6_3_height.0),
            ..Default::default()
        })
        .expect("failed to set NU6.3 activation height")
        .clear_funding_streams()
        .to_network()
        .expect("failed to build configured network");

    let mut tx = v5_transactions(Network::new_default_testnet().block_iter())
        .find(|tx| tx.orchard_shielded_data().is_some())
        .expect("test vectors include a transaction with Orchard shielded data");

    *tx.inputs_mut() = vec![transparent::Input::Coinbase {
        height: nu6_3_height,
        data: vec![],
        sequence: u32::MAX,
    }];

    *tx.orchard_value_balance_mut()
        .expect("transaction has Orchard shielded data") = Amount::<NegativeAllowed>::zero();

    assert!(tx.is_coinbase());
    assert_eq!(
        check::coinbase_has_no_orchard_shielded_data(&tx, nu6_3_height, &network),
        Err(TransactionError::CoinbaseHasOrchardShieldedData),
        "coinbase Orchard bundles are rejected after NU6.3"
    );
    assert_eq!(
        check::disabled_add_to_orchard_pool(&tx, nu6_3_height, &network),
        Ok(()),
        "zero-balance coinbase Orchard bundles need the structural check"
    );
    assert_eq!(
        check::coinbase_has_no_orchard_shielded_data(
            &tx,
            (nu6_3_height - 1).expect("NU6.3 is not genesis"),
            &network,
        ),
        Ok(()),
        "coinbase Orchard bundles are still allowed before NU6.3"
    );
    assert_eq!(
        check::coinbase_has_no_orchard_shielded_data(&tx, nu6_3_height, &Network::Mainnet),
        Ok(()),
        "the rule is inactive when NU6.3 is unscheduled"
    );
}

/// Checks that Heartwood onward, all Sapling and Orchard outputs in coinbase txs decrypt to a note
/// plaintext, i.e. the procedure in § 4.20.3 ‘Decryption using a Full Viewing Key (Sapling and
/// Orchard )’ does not return ⊥, using a sequence of 32 zero bytes as the outgoing viewing key. We
/// will refer to such a sequence as the _zero key_.
#[test]
fn coinbase_outputs_are_decryptable() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    for net in Network::iter() {
        let mut tested_post_heartwood_shielded_coinbase_tx = false;
        let mut tested_pre_heartwood_shielded_coinbase_tx = false;

        let mut tested_post_heartwood_unshielded_coinbase_tx = false;
        let mut tested_pre_heartwood_unshielded_coinbase_tx = false;

        let mut tested_post_heartwood_shielded_non_coinbase_tx = false;
        let mut tested_pre_heartwood_shielded_non_coinbase_tx = false;

        let mut tested_post_heartwood_unshielded_non_coinbase_tx = false;
        let mut tested_pre_heartwood_unshielded_non_coinbase_tx = false;

        for (height, block) in net.block_iter() {
            let block = block.zcash_deserialize_into::<Block>().expect("block");
            let height = Height(*height);
            let is_heartwood = height >= NetworkUpgrade::Heartwood.activation_height(&net).unwrap();
            let coinbase = block.transactions.first().expect("coinbase transaction");

            if coinbase.has_shielded_outputs() && is_heartwood {
                tested_post_heartwood_shielded_coinbase_tx = true;
                check::coinbase_outputs_are_decryptable(coinbase, &net, height).expect(
                    "post-Heartwood shielded coinbase outputs must be decryptable with the zero key",
                );
            }

            if coinbase.has_shielded_outputs() && !is_heartwood {
                tested_pre_heartwood_shielded_coinbase_tx = true;
                check::coinbase_outputs_are_decryptable(coinbase, &net, height)
                    .expect("the consensus rule does not apply to pre-Heartwood txs");
            }

            if !coinbase.has_shielded_outputs() && is_heartwood {
                tested_post_heartwood_unshielded_coinbase_tx = true;
                check::coinbase_outputs_are_decryptable(coinbase, &net, height)
                    .expect("the consensus rule does not apply to txs with no shielded outputs");
            }

            if !coinbase.has_shielded_outputs() && !is_heartwood {
                tested_pre_heartwood_unshielded_coinbase_tx = true;
                check::coinbase_outputs_are_decryptable(coinbase, &net, height)
                    .expect("the consensus rule does not apply to pre-Heartwood txs");
            }

            // For non-coinbase txs, check if existing outputs are NOT decryptable with an all-zero
            // key, if applicable.
            for non_coinbase in block.transactions.iter().skip(1) {
                if non_coinbase.has_shielded_outputs() && is_heartwood {
                    tested_post_heartwood_shielded_non_coinbase_tx = true;
                    assert_eq!(
                        check::coinbase_outputs_are_decryptable(non_coinbase, &net, height),
                        Err(TransactionError::NotCoinbase)
                    )
                }

                if non_coinbase.has_shielded_outputs() && !is_heartwood {
                    tested_pre_heartwood_shielded_non_coinbase_tx = true;
                    check::coinbase_outputs_are_decryptable(non_coinbase, &net, height)
                        .expect("the consensus rule does not apply to pre-Heartwood txs");
                }

                if !non_coinbase.has_shielded_outputs() && is_heartwood {
                    tested_post_heartwood_unshielded_non_coinbase_tx = true;
                    check::coinbase_outputs_are_decryptable(non_coinbase, &net, height).expect(
                        "the consensus rule does not apply to txs with no shielded outputs",
                    );
                }

                if !non_coinbase.has_shielded_outputs() && !is_heartwood {
                    tested_pre_heartwood_unshielded_non_coinbase_tx = true;
                    check::coinbase_outputs_are_decryptable(non_coinbase, &net, height)
                        .expect("the consensus rule does not apply to pre-Heartwood txs");
                }
            }
        }

        assert!(tested_post_heartwood_shielded_coinbase_tx);
        // We have no pre-Heartwood shielded coinbase txs.
        assert!(!tested_pre_heartwood_shielded_coinbase_tx);
        assert!(tested_post_heartwood_unshielded_coinbase_tx);
        assert!(tested_pre_heartwood_unshielded_coinbase_tx);
        assert!(tested_post_heartwood_shielded_non_coinbase_tx);
        assert!(tested_pre_heartwood_shielded_non_coinbase_tx);
        assert!(tested_post_heartwood_unshielded_non_coinbase_tx);
        assert!(tested_pre_heartwood_unshielded_non_coinbase_tx);
    }

    Ok(())
}

/// Given an Orchard action as a base, fill fields related to note encryption
/// from the given test vector and returned the modified action.
fn fill_action_with_note_encryption_test_vector(
    action: &Action,
    v: &zakura_test::vectors::TestVector,
) -> Action {
    let mut action = action.clone();
    action.cv = v.cv_net.try_into().expect("test vector must be valid");
    action.cm_x = pallas::Base::from_repr(v.cmx).unwrap();
    action.nullifier = v.rho.try_into().expect("test vector must be valid");
    action.ephemeral_key = v
        .ephemeral_key
        .try_into()
        .expect("test vector must be valid");
    action.out_ciphertext = v.c_out.into();
    action.enc_ciphertext = v.c_enc.into();
    action
}

/// Test if shielded coinbase outputs are decryptable with an all-zero outgoing viewing key.
#[test]
fn coinbase_outputs_are_decryptable_for_fake_v5_blocks() {
    for v in zakura_test::vectors::ORCHARD_NOTE_ENCRYPTION_ZERO_VECTOR.iter() {
        for net in Network::iter() {
            let mut transaction = v5_transactions(net.block_iter())
                .find(|tx| tx.is_coinbase())
                .expect("coinbase V5 tx");

            let shielded_data = insert_fake_orchard_shielded_data(&mut transaction);
            shielded_data.flags = Flags::ENABLE_OUTPUTS;

            let action = fill_action_with_note_encryption_test_vector(
                &shielded_data.actions.first().action,
                v,
            );
            let sig = shielded_data.actions.first().spend_auth_sig;
            shielded_data.actions = vec![AuthorizedAction::from_parts(action, sig)]
                .try_into()
                .unwrap();

            assert_eq!(
                check::coinbase_outputs_are_decryptable(
                    &transaction,
                    &net,
                    NetworkUpgrade::Nu5.activation_height(&net).unwrap(),
                ),
                Ok(())
            );
        }
    }
}

/// Test if random shielded outputs are NOT decryptable with an all-zero outgoing viewing key.
#[test]
fn shielded_outputs_are_not_decryptable_for_fake_v5_blocks() {
    for v in zakura_test::vectors::ORCHARD_NOTE_ENCRYPTION_VECTOR.iter() {
        for net in Network::iter() {
            let mut tx = v5_transactions(net.block_iter())
                .find(|tx| tx.is_coinbase())
                .expect("V5 coinbase tx");

            let shielded_data = insert_fake_orchard_shielded_data(&mut tx);
            shielded_data.flags = Flags::ENABLE_OUTPUTS;

            let action = fill_action_with_note_encryption_test_vector(
                &shielded_data.actions.first().action,
                v,
            );
            let sig = shielded_data.actions.first().spend_auth_sig;
            shielded_data.actions = vec![AuthorizedAction::from_parts(action, sig)]
                .try_into()
                .unwrap();

            assert_eq!(
                check::coinbase_outputs_are_decryptable(
                    &tx,
                    &net,
                    NetworkUpgrade::Nu5.activation_height(&net).unwrap(),
                ),
                Err(TransactionError::CoinbaseOutputsNotDecryptable)
            );
        }
    }
}

#[tokio::test]
async fn mempool_zip317_error() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Nu5
        .activation_height(&Network::Mainnet)
        .expect("Nu5 activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");

    // This transaction has both an insufficient fee and a standard P2SH input whose redeem
    // script fails. ZIP-317 must reject it before the script interpreter is invoked.
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        false,
        0,
        Amount::try_from(10).expect("valid amount"),
    );

    // Create a non-coinbase V5 tx.
    let tx = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        network_upgrade: NetworkUpgrade::Nu5,
        expiry_height: height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    // Mempool refuses to add this transaction into storage.
    assert!(verifier_response.is_err());
    assert_eq!(
        verifier_response.err(),
        Some(TransactionError::Zip317(zip317::Error::UnpaidActions))
    );
}

#[tokio::test]
async fn mempool_zip317_uses_nu8_fees_at_the_activation_height() {
    let network = Network::new_default_testnet();
    let activation = NetworkUpgrade::Nu8.activation_height(&network).unwrap();
    let before = (activation - 1).unwrap();
    let previous_upgrade = NetworkUpgrade::current(&network, before);

    // Seven 43-byte P2SH inputs total 301 bytes: three actions before NU8, two at NU8.
    let mut inputs = Vec::new();
    let mut utxos = HashMap::new();
    for index in 0..7 {
        let (input, _, funding) = mock_transparent_transfer(
            (before - 1).unwrap(),
            true,
            index,
            1_000.try_into().unwrap(),
        );
        inputs.push(input);
        utxos.extend(funding);
    }
    let state = service_fn(move |request| {
        let response = match request {
            zakura_state::Request::UnspentBestChainUtxo(outpoint) => {
                zakura_state::Response::UnspentBestChainUtxo(Some(utxos[&outpoint].utxo.clone()))
            }
            zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_) => {
                zakura_state::Response::ValidBestChainTipNullifiersAndAnchors
            }
            other => panic!("unexpected state request: {other:?}"),
        };
        async move { Ok::<_, BoxError>(response) }
    });

    for (height, upgrade) in [
        (before, previous_upgrade),
        (activation, NetworkUpgrade::Nu8),
    ] {
        let tx = Transaction::V5 {
            inputs: inputs.clone(),
            outputs: vec![transparent_output(6_200)],
            lock_time: LockTime::unlocked(),
            network_upgrade: upgrade,
            expiry_height: activation,
            sapling_shielded_data: None,
            orchard_shielded_data: None,
        };
        let mut transaction = zakura_chain::transaction::UnminedTx::from(tx);
        // Start with the pre-activation estimate so admission must price the target block.
        transaction.set_fee_upgrade(previous_upgrade);
        let result = Verifier::new_for_tests(&network, state.clone())
            .oneshot(Request::Mempool {
                transaction,
                height,
            })
            .await;
        if height == before {
            assert_eq!(
                result.unwrap_err(),
                TransactionError::Zip317(zip317::Error::UnpaidActions)
            );
        } else {
            let super::Response::Mempool { transaction, .. } = result.unwrap() else {
                panic!("expected a verified mempool transaction");
            };
            assert_eq!(transaction.conventional_actions, 2);
            assert_eq!(transaction.unpaid_actions, 0);
        }
    }
}

#[tokio::test]
async fn mempool_zip317_ok() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Nu5
        .activation_height(&Network::Mainnet)
        .expect("Nu5 activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");

    // Will produce a big enough miner fee to pass the check.
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10_001).expect("valid amount"),
    );

    // Create a non-coinbase V5 tx.
    let tx = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        network_upgrade: NetworkUpgrade::Nu5,
        expiry_height: height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    assert!(
        verifier_response.is_ok(),
        "expected successful verification, got: {verifier_response:?}"
    );
}

#[tokio::test]
async fn mempool_transaction_with_sufficient_fee_is_rejected_by_script() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Nu5
        .activation_height(&Network::Mainnet)
        .expect("Nu5 activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");

    // The fee passes ZIP-317, but the standard P2SH input's redeem script fails.
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        false,
        0,
        Amount::try_from(10_001).expect("valid amount"),
    );

    let tx = Transaction::V5 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        network_upgrade: NetworkUpgrade::Nu5,
        expiry_height: height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    tokio::spawn(async move {
        state
            .expect_request(zakura_state::Request::UnspentBestChainUtxo(input_outpoint))
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::UnspentBestChainUtxo(
                known_utxos
                    .get(&input_outpoint)
                    .map(|utxo| utxo.utxo.clone()),
            ));

        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("verifier should call mock state service with correct request")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    assert_eq!(
        verifier_response,
        Err(TransactionError::Script(
            zakura_script::Error::ScriptInvalid
        ))
    );
}

/// Regression test for the whole-transaction mempool bypass removed in Zebra PR #10494.
///
/// The mock mempool can return a valid transaction with the same txid as the block transaction,
/// whose authorizing data is corrupted. Current Zakura does not query that verdict during block
/// verification; if the old bypass is reintroduced, the mock response makes the block skip its
/// normal checks and this test fails.
///
/// This does not populate or exercise the Halo2 proof cache. See
/// [`the_halo2_cache_is_reused_only_for_the_transaction_that_earned_it`] for that coverage.
#[tokio::test(flavor = "multi_thread")]
async fn block_with_garbage_orchard_proofs_is_rejected() {
    use zakura_chain::{primitives::Halo2Proof, transaction::VerifiedUnminedTx};

    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let (mempool_setup_tx, mempool_setup_rx) = tokio::sync::oneshot::channel();
    let verifier = Verifier::new(&Network::Mainnet, state.clone(), mempool_setup_rx);
    let verifier = Buffer::new(verifier, 1);

    mempool_setup_tx
        .send(mempool.clone())
        .ok()
        .expect("send should succeed");

    let height = NetworkUpgrade::Nu6
        .activation_height(&Network::Mainnet)
        .expect("Nu6 activation height is specified");
    let fund_height = (height - 1).expect("too small");
    let (input, output, known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("invalid value"),
    );

    let mut tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu6,
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::min_lock_time_timestamp(),
        expiry_height: height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    // Reach proof validation instead of failing the bundle's flag check first.
    insert_fake_orchard_shielded_data(&mut tx).flags = Flags::ENABLE_SPENDS;

    let tx_hash = tx.hash();
    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("not coinbase"),
    };

    // corrupt only auth data, txid stays the same (ZIP-244)
    let mut garbage_tx = tx.clone();
    let od = garbage_tx.orchard_shielded_data_mut().unwrap();
    od.proof = Halo2Proof(vec![0xDE, 0xAD, 0xBE, 0xEF]);
    od.binding_sig = [0xFF; 64].into();
    for action in od.actions.iter_mut() {
        action.spend_auth_sig = [0xFF; 64].into();
    }
    assert_eq!(tx.hash(), garbage_tx.hash());

    // Arm the mock mempool with a valid same-txid version. The current block verifier does not
    // query it, but the removed whole-transaction bypass would.
    let spent_output = known_utxos
        .get(&input_outpoint)
        .unwrap()
        .utxo
        .output
        .clone();
    let verified_tx = VerifiedUnminedTx::new(
        tx.clone().into(),
        Amount::try_from(10000).unwrap(),
        0,
        0,
        Arc::new(vec![spent_output]),
    )
    .unwrap();

    let mut mc = mempool.clone();
    tokio::spawn(async move {
        mc.expect_request(mempool::Request::TransactionWithDepsByMinedId(tx_hash))
            .await
            .unwrap()
            .respond(mempool::Response::TransactionWithDeps {
                transaction: verified_tx,
                dependencies: [input_outpoint.hash].into(),
            });
    });
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    // submit garbage version as block tx, must be rejected
    let resp = verifier
        .clone()
        .oneshot(Request::Block {
            transaction_id: garbage_tx.unmined_id(),
            transaction: Arc::new(garbage_tx).into(),
            known_outpoint_hashes: Arc::new([input_outpoint.hash].into()),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            height,
            time: Utc::now(),
        })
        .await;

    let error = resp
        .expect_err("garbage proof must be rejected")
        .downcast::<TransactionError>()
        .expect("rejection must come from transaction validation, not a closed service");
    assert_eq!(*error, TransactionError::OrchardProofSize);
}

/// A block transaction mined past its expiry height is rejected.
///
/// This is baseline coverage for the height-dependent check. It does not populate either a
/// transaction-verdict cache or the Halo2 proof cache: the transaction is transparent-only and is
/// submitted only as a block request. The Halo2 cache expiry regression is covered by
/// [`the_halo2_cache_is_reused_only_for_the_transaction_that_earned_it`].
#[tokio::test(flavor = "multi_thread")]
async fn block_transaction_past_expiry_height_is_rejected() {
    let _init_guard = zakura_test::init();

    let network = Network::Mainnet;

    // Heights used in the scenario:
    //   H   = canopy_height    (local best tip while the attack occurs)
    //   H+1 = mempool_height   (nExpiryHeight; tx is valid for mempool admission here)
    //   H+2 = expired_block_height (block height at which the tx has expired)
    let canopy_height = NetworkUpgrade::Canopy
        .activation_height(&network)
        .expect("Canopy activation height is specified");
    let mempool_height = (canopy_height + 1).expect("mempool height should be valid");
    let expired_block_height = (canopy_height + 2).expect("expired block height should be valid");
    let fund_height = (canopy_height - 1).expect("fund height should be valid");

    let (input, output, _known_utxos) = mock_transparent_transfer(
        fund_height,
        true,
        0,
        Amount::try_from(10001).expect("valid value"),
    );

    // V4 transaction with nExpiryHeight = mempool_height (H+1).
    // Valid in block H+1 (block_height == expiry_height) but expired in H+2
    // (block_height > expiry_height).  LockTime::unlocked() avoids a
    // BestChainNextMedianTimePast state query, keeping the test simpler.
    let tx = Transaction::V4 {
        inputs: vec![input],
        outputs: vec![output],
        lock_time: LockTime::unlocked(),
        expiry_height: mempool_height,
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let tx_id = tx.unmined_id();
    let input_outpoint = match tx.inputs()[0] {
        transparent::Input::PrevOut { outpoint, .. } => outpoint,
        transparent::Input::Coinbase { .. } => panic!("requires a non-coinbase transaction"),
    };

    let mempool: MockService<_, _, _, _> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, _> = MockService::build().for_unit_tests();
    let (mempool_setup_tx, mempool_setup_rx) = tokio::sync::oneshot::channel();
    let verifier = Verifier::new(&network, state.clone(), mempool_setup_rx);
    let verifier = Buffer::new(verifier, 1);

    mempool_setup_tx
        .send(mempool.clone())
        .ok()
        .expect("send should succeed");

    // Submit the transaction at H+2, where it is expired because H+2 > nExpiryHeight.
    let result = timeout(
        test_timeout(),
        verifier.clone().oneshot(Request::Block {
            transaction_id: tx_id,
            transaction: Arc::new(tx.clone()).into(),
            known_outpoint_hashes: Arc::new([input_outpoint.hash].into()),
            known_utxos: Arc::new(HashMap::new()),
            parent_utxos: Arc::new(HashMap::new()),
            height: expired_block_height,
            time: Utc::now(),
        }),
    )
    .await
    .expect("block request should not time out");

    // Buffer boxes the service error, so downcast to check the specific variant.
    let err = result.expect_err(
        "expected block verification to fail for a transaction with expired nExpiryHeight",
    );
    let tx_err = err
        .downcast::<TransactionError>()
        .expect("error should downcast to TransactionError");
    assert!(
        matches!(*tx_err, TransactionError::ExpiredTransaction { .. }),
        "expected ExpiredTransaction error for block at height {expired_block_height:?} with \
         nExpiryHeight {mempool_height:?}; got: {tx_err:?}"
    );
}

/// Test the mempool standardness gate that runs before script verification:
/// a P2SH input whose redeem script exceeds `MAX_P2SH_SIGOPS` (15) must be rejected,
/// while a redeem script at the limit is accepted.
#[test]
fn mempool_standard_input_scripts_limits_p2sh_redeem_sigops() {
    let _init_guard = zakura_test::init();

    const OP_CHECKSIG: u8 = 0xac;

    // scriptPubKey: OP_HASH160 <20 bytes> OP_EQUAL
    let mut p2sh_lock_bytes = vec![0xa9, 0x14];
    p2sh_lock_bytes.extend_from_slice(&[0u8; 20]);
    p2sh_lock_bytes.push(0x87);

    let spent_output = transparent::Output {
        value: Amount::try_from(1_000_000).expect("valid amount"),
        lock_script: transparent::Script::new(&p2sh_lock_bytes),
    };

    // A scriptSig with a single direct push of `sigops` OP_CHECKSIGs: for a P2SH spend, the pushed
    // data is the (non-standard) redeem script, and each OP_CHECKSIG counts as one accurate sigop.
    let unlock_bytes_with_sigops = |sigops: usize| {
        let mut unlock_bytes = vec![u8::try_from(sigops).expect("small test count")];
        unlock_bytes.extend_from_slice(&vec![OP_CHECKSIG; sigops]);
        unlock_bytes
    };

    let tx_spending = |unlock_bytes: &[u8]| Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(unlock_bytes),
            sequence: u32::MAX,
        }],
        outputs: vec![spent_output.clone()],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    // A non-standard redeem script at the standardness limit is accepted.
    let tx = tx_spending(&unlock_bytes_with_sigops(15));
    assert_eq!(
        check::mempool_standard_input_scripts(&tx, std::slice::from_ref(&spent_output)),
        Ok(()),
        "P2SH redeem script with MAX_P2SH_SIGOPS sigops should be standard"
    );

    // One sigop above the limit is rejected before script verification.
    let tx = tx_spending(&unlock_bytes_with_sigops(16));
    assert_eq!(
        check::mempool_standard_input_scripts(&tx, std::slice::from_ref(&spent_output)),
        Err(TransactionError::NonStandardInputs),
        "P2SH redeem script above MAX_P2SH_SIGOPS should be rejected"
    );
}

/// Builds a V5 transaction whose inputs each spend a P2SH output with a non-standard redeem
/// script of the given number of `OP_CHECKSIG`s, and returns it with the outputs it spends.
///
/// Each redeem script is within `MAX_P2SH_SIGOPS`, so every input is standard on its own. The
/// redeem scripts do not hash to the spent `scriptPubKey`, so script verification fails.
fn p2sh_transaction_with_redeem_sigops(
    redeem_sigops: &[u8],
    expiry_height: Height,
) -> (Transaction, Vec<transparent::Output>) {
    const OP_CHECKSIG: u8 = 0xac;

    // scriptPubKey: OP_HASH160 <20 bytes> OP_EQUAL
    let mut p2sh_lock_bytes = vec![0xa9, 0x14];
    p2sh_lock_bytes.extend_from_slice(&[0u8; 20]);
    p2sh_lock_bytes.push(0x87);

    let spent_output = transparent::Output {
        value: Amount::try_from(1_000_000).expect("valid amount"),
        lock_script: transparent::Script::new(&p2sh_lock_bytes),
    };

    let inputs = redeem_sigops
        .iter()
        .zip(0u32..)
        .map(|(&sigops, index)| {
            // A single direct push of `sigops` OP_CHECKSIGs: the pushed data is the redeem
            // script, and each OP_CHECKSIG counts as one accurate sigop.
            let mut unlock_bytes = vec![sigops];
            unlock_bytes.extend_from_slice(&vec![OP_CHECKSIG; usize::from(sigops)]);

            transparent::Input::PrevOut {
                outpoint: transparent::OutPoint {
                    hash: Hash([1u8; 32]),
                    index,
                },
                unlock_script: transparent::Script::new(&unlock_bytes),
                sequence: u32::MAX,
            }
        })
        .collect();

    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs,
        // A P2SH output has no legacy sigops, so the total is the sum of `redeem_sigops`.
        outputs: vec![spent_output.clone()],
        lock_time: LockTime::unlocked(),
        expiry_height,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    (tx, vec![spent_output; redeem_sigops.len()])
}

/// Test the mempool sigop total that runs before script verification: inputs that are each
/// within `MAX_P2SH_SIGOPS` must still be rejected when the transaction's total exceeds
/// `MAX_STANDARD_TX_SIGOPS` (4000), while a total at the limit is accepted.
#[test]
fn mempool_standard_sigops_limits_the_legacy_and_p2sh_total() {
    let _init_guard = zakura_test::init();

    // 266 inputs of 15 sigops and one of 10: exactly 4000.
    let mut redeem_sigops = vec![15u8; 266];
    redeem_sigops.push(10);

    let (tx, spent_outputs) = p2sh_transaction_with_redeem_sigops(&redeem_sigops, Height(0));
    assert_eq!(
        check::mempool_standard_sigops(&tx, &spent_outputs, &[]),
        Ok(()),
        "a transaction with MAX_STANDARD_TX_SIGOPS sigops should be standard"
    );

    // One more sigop, still with every input within the per-input limit.
    *redeem_sigops.last_mut().expect("the list is not empty") = 11;

    let (tx, spent_outputs) = p2sh_transaction_with_redeem_sigops(&redeem_sigops, Height(0));
    assert_eq!(
        check::mempool_standard_sigops(&tx, &spent_outputs, &[]),
        Err(TransactionError::NonStandardSigops { sigops: 4001 }),
        "a transaction above MAX_STANDARD_TX_SIGOPS should be rejected"
    );
}

/// A mempool transaction above `MAX_STANDARD_TX_SIGOPS` is rejected as non-standard before its
/// scripts are verified.
///
/// Every input is standard on its own and fails in the script interpreter, and the fee passes
/// ZIP-317. So a verifier that ran the scripts first would return a script error instead.
#[tokio::test]
async fn mempool_transaction_above_the_standard_sigop_total_skips_script_verification() {
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(&Network::Mainnet, state.clone());

    let height = NetworkUpgrade::Nu5
        .activation_height(&Network::Mainnet)
        .expect("Nu5 activation height is specified");
    let fund_height = (height - 1).expect("fake source fund block height is too small");

    // 267 inputs of 15 sigops: 4005.
    let (tx, spent_outputs) = p2sh_transaction_with_redeem_sigops(&[15; 267], height);
    let spent_utxo = transparent::Utxo::new(spent_outputs[0].clone(), fund_height, false);

    tokio::spawn(async move {
        // Answers every state request until the verifier stops sending them.
        while let Ok(responder) = state.expect_request_that(|_| true).await {
            let response = match responder.request() {
                zakura_state::Request::UnspentBestChainUtxo(_) => {
                    zakura_state::Response::UnspentBestChainUtxo(Some(spent_utxo.clone()))
                }
                zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_) => {
                    zakura_state::Response::ValidBestChainTipNullifiersAndAnchors
                }
                request => panic!("unexpected state request: {request:?}"),
            };
            responder.respond(response);
        }
    });

    let verifier_response = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height,
        })
        .await;

    assert_eq!(
        verifier_response,
        Err(TransactionError::NonStandardSigops { sigops: 4005 })
    );
}

/// Test the mempool standardness gate that runs before script verification:
/// spending a non-standard (high-sigop) scriptPubKey must be rejected via `AreInputsStandard`,
/// so the interpreter is never asked to run its signature operations; a genuinely standard
/// P2PKH input is accepted.
#[test]
fn mempool_standard_input_scripts_rejects_nonstandard_spent_output() {
    let _init_guard = zakura_test::init();

    let tx_spending = |unlock_bytes: &[u8], spent_output: &transparent::Output| Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(unlock_bytes),
            sequence: u32::MAX,
        }],
        outputs: vec![spent_output.clone()],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    // A non-standard spent scriptPubKey (50 x OP_CHECKSIG) is not a recognized standard type, so
    // the input is rejected before verification would run its 50 signature checks. This is the
    // non-P2SH counterpart of the P2SH redeem-script limit: without classifying the spent output,
    // a peer could plant such a UTXO and drive expensive verification with a cheap spend.
    let nonstandard_output = transparent::Output {
        value: Amount::try_from(1_000_000).expect("valid amount"),
        lock_script: transparent::Script::new(&[0xac; 50]),
    };
    let tx = tx_spending(&[0x01, 0xaa], &nonstandard_output);
    assert_eq!(
        check::mempool_standard_input_scripts(&tx, std::slice::from_ref(&nonstandard_output)),
        Err(TransactionError::NonStandardInputs),
        "spending a non-standard scriptPubKey should be rejected before script verification"
    );

    // A genuinely standard P2PKH input (2 scriptSig pushes: sig + pubkey) is accepted.
    let mut p2pkh_lock_bytes = vec![0x76, 0xa9, 0x14];
    p2pkh_lock_bytes.extend_from_slice(&[0u8; 20]);
    p2pkh_lock_bytes.extend_from_slice(&[0x88, 0xac]);
    let p2pkh_output = transparent::Output {
        value: Amount::try_from(1_000_000).expect("valid amount"),
        lock_script: transparent::Script::new(&p2pkh_lock_bytes),
    };
    let tx = tx_spending(&[0x01, 0xaa, 0x01, 0xbb], &p2pkh_output);
    assert_eq!(
        check::mempool_standard_input_scripts(&tx, std::slice::from_ref(&p2pkh_output)),
        Ok(()),
        "a standard P2PKH input with the correct stack depth should be accepted"
    );
}

/// Test the mempool standardness gate that runs before script verification:
/// non-push-only and oversized scriptSigs must be rejected, so signature operations
/// can't be hidden in a scriptSig that the interpreter would execute.
#[test]
fn mempool_standard_input_scripts_rejects_nonstandard_script_sigs() {
    let _init_guard = zakura_test::init();

    // scriptPubKey: OP_DUP OP_HASH160 <20 bytes> OP_EQUALVERIFY OP_CHECKSIG
    let mut p2pkh_lock_bytes = vec![0x76, 0xa9, 0x14];
    p2pkh_lock_bytes.extend_from_slice(&[0u8; 20]);
    p2pkh_lock_bytes.extend_from_slice(&[0x88, 0xac]);

    let spent_output = transparent::Output {
        value: Amount::try_from(1_000_000).expect("valid amount"),
        lock_script: transparent::Script::new(&p2pkh_lock_bytes),
    };

    let tx_spending = |unlock_bytes: &[u8]| Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(unlock_bytes),
            sequence: u32::MAX,
        }],
        outputs: vec![spent_output.clone()],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    // A scriptSig containing an operation (OP_CHECKSIG) instead of only pushes is rejected.
    let tx = tx_spending(&[0xac]);
    assert_eq!(
        check::mempool_standard_input_scripts(&tx, std::slice::from_ref(&spent_output)),
        Err(TransactionError::NonStandardScriptSigNotPushOnly { input_index: 0 }),
        "non-push-only scriptSig should be rejected"
    );

    // A push-only scriptSig above MAX_STANDARD_SCRIPTSIG_SIZE (1650) bytes is rejected:
    // OP_PUSHDATA2 <1648 little-endian> <1648 bytes> is 1651 bytes in total.
    let mut oversized_unlock_bytes = vec![0x4d, 0x70, 0x06];
    oversized_unlock_bytes.extend_from_slice(&[0u8; 1648]);
    let tx = tx_spending(&oversized_unlock_bytes);
    assert_eq!(
        check::mempool_standard_input_scripts(&tx, std::slice::from_ref(&spent_output)),
        Err(TransactionError::NonStandardScriptSigSize {
            input_index: 0,
            size: 1651,
        }),
        "oversized scriptSig should be rejected"
    );
}

// Unit tests for the private scriptSig-analysis helpers used by `check::are_inputs_standard`.

#[test]
fn count_script_push_ops_counts_pushes() {
    let _init_guard = zakura_test::init();
    // OP_0 <push 1 byte> <push 1 byte>
    assert_eq!(
        check::count_script_push_ops(&[0x00, 0x01, 0xaa, 0x01, 0xbb]),
        3
    );
}

#[test]
fn count_script_push_ops_empty_script() {
    let _init_guard = zakura_test::init();
    assert_eq!(check::count_script_push_ops(&[]), 0);
}

#[test]
fn count_script_push_ops_pushdata_variants() {
    let _init_guard = zakura_test::init();
    // OP_PUSHDATA1 <len=3> <3 bytes>
    assert_eq!(
        check::count_script_push_ops(&[0x4c, 0x03, 0xaa, 0xbb, 0xcc]),
        1
    );
    // OP_PUSHDATA2 <len=3 LE> <3 bytes>
    assert_eq!(
        check::count_script_push_ops(&[0x4d, 0x03, 0x00, 0xaa, 0xbb, 0xcc]),
        1
    );
    // OP_PUSHDATA4 <len=2 LE> <2 bytes>
    assert_eq!(
        check::count_script_push_ops(&[0x4e, 0x02, 0x00, 0x00, 0x00, 0xaa, 0xbb]),
        1
    );
}

#[test]
fn count_script_push_ops_truncated_script() {
    let _init_guard = zakura_test::init();
    // OP_PUSHBYTES_10 with only 3 bytes: the incomplete push errors and is filtered out.
    assert_eq!(check::count_script_push_ops(&[0x0a, 0xaa, 0xbb, 0xcc]), 0);
}

#[test]
fn extract_p2sh_redeemed_script_extracts_last_push() {
    let _init_guard = zakura_test::init();
    // <push "abc"> <push "de">: the redeemed script is the last push.
    let unlock_script = transparent::Script::new(&[0x03, 0x61, 0x62, 0x63, 0x02, 0x64, 0x65]);
    assert_eq!(
        check::extract_p2sh_redeemed_script(&unlock_script),
        Some(vec![0x64, 0x65])
    );
}

#[test]
fn extract_p2sh_redeemed_script_empty_script() {
    let _init_guard = zakura_test::init();
    assert!(check::extract_p2sh_redeemed_script(&transparent::Script::new(&[])).is_none());
}

#[test]
fn script_sig_args_expected_values() {
    use zcash_script::solver::ScriptKind;

    let _init_guard = zakura_test::init();

    // Build a P2PK lock script: <compressed_pubkey> OP_CHECKSIG
    fn p2pk_lock_script(pubkey: &[u8; 33]) -> transparent::Script {
        let mut s = Vec::with_capacity(1 + 33 + 1);
        s.push(0x21); // OP_PUSHBYTES_33
        s.extend_from_slice(pubkey);
        s.push(0xac); // OP_CHECKSIG
        transparent::Script::new(&s)
    }

    // Build a bare multisig lock script: OP_<required> <pubkeys...> OP_<total> OP_CHECKMULTISIG
    fn multisig_lock_script(required: u8, pubkeys: &[&[u8; 33]]) -> transparent::Script {
        let mut s = Vec::new();
        s.push(0x50 + required); // OP_1..=OP_16
        for pk in pubkeys {
            s.push(0x21); // OP_PUSHBYTES_33
            s.extend_from_slice(*pk);
        }
        s.push(0x50 + pubkeys.len() as u8); // OP_N total
        s.push(0xae); // OP_CHECKMULTISIG
        transparent::Script::new(&s)
    }

    // P2PKH: sig + pubkey.
    assert_eq!(
        check::script_sig_args_expected(&ScriptKind::PubKeyHash { hash: [0xaa; 20] }),
        Some(2)
    );
    // P2SH: the redeemed script push.
    assert_eq!(
        check::script_sig_args_expected(&ScriptKind::ScriptHash { hash: [0xbb; 20] }),
        Some(1)
    );
    // OP_RETURN: non-standard to spend.
    assert_eq!(
        check::script_sig_args_expected(&ScriptKind::NullData { data: vec![] }),
        None
    );

    // P2PK: sig only (classified via the solver).
    let p2pk_kind = check::standard_script_kind(&p2pk_lock_script(&[0x02; 33]))
        .expect("P2PK should be a standard script kind");
    assert_eq!(check::script_sig_args_expected(&p2pk_kind), Some(1));

    // 1-of-1 multisig: OP_0 + 1 sig.
    let ms_kind = multisig_lock_script(1, &[&[0x02; 33]]);
    let ms_kind = check::standard_script_kind(&ms_kind)
        .expect("1-of-1 multisig should be a standard script kind");
    assert_eq!(check::script_sig_args_expected(&ms_kind), Some(2));
}

// The Halo2 proof cache, exercised through the production transaction verifier.
//
// The unit tests in `primitives::halo2::tests` drive a hand-built `Cached` over a synthetic inner
// service. What follows drives the real `Request::Mempool` and `Request::Block` flows over the
// real global verifier, which is what production uses.

/// The mock state service the cache test verifies against.
type CacheTestState = MockService<
    zakura_state::Request,
    zakura_state::Response,
    zakura_test::mock_service::PropTestAssertion,
    BoxError,
>;

/// The mock mempool service the cache test verifies against.
type CacheTestMempool = MockService<
    mempool::Request,
    mempool::Response,
    zakura_test::mock_service::PropTestAssertion,
    BoxError,
>;

/// The transaction verifier the cache test drives.
///
/// Unbuffered, so failures arrive as a typed [`TransactionError`] rather than a boxed one.
/// Requests are issued in sequence, so one `&mut` handle is enough.
type CacheTestVerifier = Verifier<CacheTestState, CacheTestMempool>;

/// Returns the real mainnet Orchard transaction that the cache test drives through the verifier.
///
/// Selected from the mainnet test blocks for what full verification needs:
///
///   * an Orchard bundle, which is what the cache holds;
///   * no transparent inputs, so its sighash does not depend on previous outputs that the test
///     vectors do not carry;
///   * a fee covering its own actions, so the mempool's ZIP-317 policy accepts it; and
///   * no Sapling bundle, which keeps the test on the Halo2 verifier rather than also loading the
///     Sapling parameters and batching Groth16 proofs that prove nothing here.
///
/// Its proof is NU5-era, so it verifies only under the pre-NU6.2 circuit key, and every height
/// used with it must be a pre-NU6.2 mainnet height.
fn cacheable_mainnet_orchard_transaction() -> Transaction {
    zakura_test::vectors::MAINNET_BLOCKS
        .values()
        .flat_map(|bytes| {
            let block: Block = bytes
                .zcash_deserialize_into()
                .expect("hard-coded test vector must deserialize");
            block.transactions.clone()
        })
        .find(|tx| {
            tx.orchard_shielded_data().is_some()
                && tx.inputs().is_empty()
                && !tx.has_sapling_shielded_data()
                && tx
                    .value_balance(&HashMap::new())
                    .ok()
                    .and_then(|balance| balance.remaining_transaction_value().ok())
                    .is_some_and(|fee| fee >= zip317::conventional_fee(tx))
        })
        .map(|tx| tx.as_ref().clone())
        .expect("the mainnet test blocks must contain a fee-paying Orchard-only transaction")
}

/// Returns the Orchard verification item the transaction verifier builds for `tx` at
/// `network_upgrade`.
///
/// Mirrors `Verifier::verify_v5_transaction`: the bundle and the sighash come from one sighasher
/// over an empty set of previous outputs, which is correct only because
/// [`cacheable_mainnet_orchard_transaction`] has no transparent inputs.
fn orchard_item(tx: &Transaction, network_upgrade: NetworkUpgrade) -> primitives::halo2::Item {
    let sighasher = tx
        .sighasher(network_upgrade, Arc::new(Vec::new()), &[])
        .expect("a mainnet Orchard transaction has a sighasher at its own network upgrade");
    let bundle = sighasher
        .orchard_bundle()
        .expect("the transaction was selected for having an Orchard bundle");

    primitives::halo2::Item::new_with_wtx_id(
        bundle,
        sighasher.sighash(HashType::ALL, None),
        tx.into(),
    )
}

/// Builds a transaction verifier over mock state and mempool services, and returns the state.
fn cache_test_verifier() -> (CacheTestVerifier, CacheTestState) {
    let state: CacheTestState = MockService::build().for_prop_tests();
    let mempool: CacheTestMempool = MockService::build().for_prop_tests();
    let (mempool_setup_tx, mempool_setup_rx) = tokio::sync::oneshot::channel();

    let verifier = Verifier::new(&Network::Mainnet, state.clone(), mempool_setup_rx);

    mempool_setup_tx
        .send(mempool)
        .ok()
        .expect("the mempool setup channel must accept the mock");

    (verifier, state)
}

/// Answers the one state query that verifying a shielded-only transaction from the mempool makes.
///
/// Block requests make none: this transaction has no transparent inputs to look up, and the
/// nullifier and anchor check is a mempool-only query.
fn respond_to_nullifier_and_anchor_check(state: &CacheTestState) {
    let mut state = state.clone();

    tokio::spawn(async move {
        state
            .expect_request_that(|req| {
                matches!(
                    req,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                )
            })
            .await
            .expect("a mempool verification must check nullifiers and anchors")
            .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
    });
}

/// Verifies `request`, leaving `verifier` usable for the next one.
async fn verify(
    verifier: &mut CacheTestVerifier,
    request: Request,
) -> Result<super::Response, TransactionError> {
    verifier
        .ready()
        .await
        .expect("the transaction verifier is always ready")
        .call(request)
        .await
}

/// Returns a block request that mines `tx` at `height`.
fn block_request(tx: &Transaction, height: block::Height) -> Request {
    Request::Block {
        transaction_id: tx.unmined_id(),
        transaction: Arc::new(tx.clone()).into(),
        known_outpoint_hashes: Arc::new(HashSet::new()),
        known_utxos: Arc::new(HashMap::new()),
        parent_utxos: Arc::new(HashMap::new()),
        height,
        time: Utc::now(),
    }
}

/// Mutations that must each force a fresh verification.
///
/// Every one is a canonical-length bit flip, so the mutated transaction still passes the
/// structural checks that run before verification. That matters most for the proof:
/// `shielded_proof_size_is_canonical` rejects a wrong-length proof long before the cache is
/// consulted, so a garbage-length proof would not exercise the cache at all.
///
/// The first three change only authorizing data, which under ZIP 244 leaves the txid unchanged.
/// That is the shape of CVE-2026-34377, and a cache keyed on the txid would answer all three with
/// the valid transaction's result. The fourth is the one field of the four that lives outside the
/// Orchard bundle: it changes the txid component of the witnessed transaction
/// ID.
const CACHE_KEY_MUTATIONS: &[(&str, fn(&mut Transaction))] = &[
    ("Halo2 proof", |tx| {
        orchard_shielded_data_for_mutation(tx).proof.0[0] ^= 1;
    }),
    ("binding signature", |tx| {
        let data = orchard_shielded_data_for_mutation(tx);
        let mut bytes = <[u8; 64]>::from(data.binding_sig);
        bytes[0] ^= 1;
        data.binding_sig = bytes.into();
    }),
    ("spend authorization signature", |tx| {
        for action in orchard_shielded_data_for_mutation(tx).actions.iter_mut() {
            let mut bytes = <[u8; 64]>::from(action.spend_auth_sig);
            bytes[0] ^= 1;
            action.spend_auth_sig = bytes.into();
        }
    }),
    ("expiry height", |tx| {
        // Raised rather than lowered, so the transaction still passes the expiry check and
        // reaches verification. Under ZIP 244 the expiry height is in the sighash, and the
        // Orchard signatures are verified against that sighash.
        let raised = (tx
            .expiry_height()
            .expect("a V5 transaction has an expiry height")
            + 1)
        .expect("a mainnet expiry height is far below the maximum");

        *tx.expiry_height_mut() = raised;
    }),
];

/// Returns `tx`'s Orchard shielded data for mutation.
fn orchard_shielded_data_for_mutation(tx: &mut Transaction) -> &mut orchard::ShieldedData {
    tx.orchard_shielded_data_mut()
        .expect("the transaction was selected for having Orchard shielded data")
}

/// The Halo2 proof cache, exercised end to end through the transaction verifier.
///
/// This is one test rather than three because all three claims need the same transaction and a
/// cold cache for it. The Halo2 verifiers are process-wide `LazyLock` statics, so only one test can
/// ever see that transaction's cache entry cold.
///
/// It runs on [`zakura_test::MULTI_THREADED_RUNTIME`] because it reaches a global verifier.
/// The batch middleware spawns that verifier's batch worker on whichever runtime first touches
/// it, so a per-test runtime would leave the worker cancelled for every test that ran afterwards.
///
/// The three claims, in order:
///
///   1. a mempool verification records the proof, and the block that mines the same transaction is
///      answered from that record instead of verifying the proof again;
///   2. the record does not carry the transaction past the height-dependent checks: the block one
///      height past its expiry is still rejected. That is the mempool bypass Zebra removed as a
///      security fix in PR #10494, and the reason this cache holds a proof rather than a verdict
///      on a transaction;
///   3. a transaction with any verification input mutated never inherits the record.
#[test]
fn the_halo2_cache_is_reused_only_for_the_transaction_that_earned_it() {
    let _init_guard = zakura_test::init();

    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let (mut verifier, state) = cache_test_verifier();

        let tx = cacheable_mainnet_orchard_transaction();
        let expiry_height = tx
            .expiry_height()
            .expect("a V5 transaction has an expiry height");
        let network_upgrade = NetworkUpgrade::current(&Network::Mainnet, expiry_height);
        let item = orchard_item(&tx, network_upgrade);
        assert_eq!(
            primitives::halo2::inner_calls_for(network_upgrade, &item),
            0,
            "this transaction's bundle must not have been verified before this test"
        );

        // 1. Chain eligibility must succeed before the mempool can dispatch proof verification.
        mempool_precheck::check_chain_gate(&mut verifier, &state, &tx, network_upgrade).await;

        assert_eq!(
            primitives::halo2::inner_calls_for(network_upgrade, &item),
            1,
            "the mempool verification must reach the inner Halo2 verifier"
        );

        mempool_precheck::check_block_skips_chain_gate(&tx, expiry_height).await;

        assert_eq!(
            primitives::halo2::inner_calls_for(network_upgrade, &item),
            1,
            "the block verification must be answered from the cache"
        );

        // 2. The cached proof does not carry the transaction past the expiry check.
        let too_late =
            (expiry_height + 1).expect("a mainnet expiry height is far below the maximum");
        let error = verify(&mut verifier, block_request(&tx, too_late))
            .await
            .expect_err("a transaction mined past its expiry height must be rejected");

        assert_eq!(
            error,
            TransactionError::ExpiredTransaction {
                expiry_height,
                block_height: too_late,
                transaction_hash: tx.hash(),
            },
            "the rejection must be the expiry rule, not some other failure"
        );

        // 3. No mutated transaction inherits the cached result.
        for (mutated_field, mutate) in CACHE_KEY_MUTATIONS {
            let mut mutated_tx = tx.clone();
            mutate(&mut mutated_tx);
            let mutated_item = orchard_item(&mutated_tx, network_upgrade);

            // A collision here would already be the failure: the mutation would inherit the
            // valid transaction's result instead of being verified.
            assert_eq!(
                primitives::halo2::inner_calls_for(network_upgrade, &mutated_item),
                0,
                "the {mutated_field} mutation must get a different cache key"
            );

            let Err(error) = verify(&mut verifier, block_request(&mutated_tx, expiry_height)).await
            else {
                panic!("a transaction with a mutated {mutated_field} must be rejected");
            };

            assert_eq!(
                error,
                TransactionError::Halo2VerificationFailed,
                "the {mutated_field} twin must fail Orchard verification"
            );

            assert_eq!(
                primitives::halo2::inner_calls_for(network_upgrade, &mutated_item),
                1,
                "the {mutated_field} mutation must reach the inner Halo2 verifier"
            );

            respond_to_nullifier_and_anchor_check(&state);
            let error = verify(
                &mut verifier,
                Request::Mempool {
                    transaction: mutated_tx.into(),
                    height: expiry_height,
                },
            )
            .await
            .expect_err("passing chain checks must not accept invalid Orchard authorization");
            assert_eq!(error, TransactionError::Halo2VerificationFailed);
        }
    });
}

/// Returns the real mainnet Sapling transaction that the Sapling cache test drives through the
/// verifier, with the network upgrade whose branch id its signatures commit to.
///
/// Selected from the mainnet test blocks for what full verification needs:
///
///   * a Sapling bundle with spends, which is what the cache holds;
///   * no transparent inputs, so its sighash does not depend on previous outputs that the test
///     vectors do not carry;
///   * no Sprout JoinSplits and no Orchard bundle, which keeps the test on the Sapling verifier;
///     and
///   * a fee covering its own inputs and outputs, so the mempool's ZIP-317 policy accepts it.
///
/// It is taken from the front of the test vectors on purpose. The other tests that verify a real
/// Sapling transaction successfully take the last matching one, so this transaction reaches the
/// process-wide Sapling verifier only here and its cache entry is cold when this test starts.
/// That precondition is asserted rather than assumed, because it depends on which transactions
/// the vectors happen to contain.
fn cacheable_mainnet_sapling_transaction() -> (NetworkUpgrade, Transaction) {
    let selected = mainnet_sapling_transactions_with_spends()
        .into_iter()
        .find(|(_, tx)| {
            tx.joinsplit_count() == 0
                && tx.orchard_shielded_data().is_none()
                && tx
                    .value_balance(&HashMap::new())
                    .ok()
                    .and_then(|balance| balance.remaining_transaction_value().ok())
                    .is_some_and(|fee| fee >= zip317::conventional_fee(tx))
        })
        .expect("the mainnet test blocks must contain a fee-paying Sapling-only transaction");

    assert_cache_fixture_is_unshared(&selected.1);

    selected
}

/// Returns the mainnet V5 Sapling transaction the V5 cache test drives through the verifier.
///
/// Same requirements as [`cacheable_mainnet_sapling_transaction`] minus the fee: no V5 Sapling
/// transaction in the vectors pays the conventional fee, so the V5 test uses block requests only
/// and never reaches the mempool's ZIP-317 policy.
fn cacheable_mainnet_v5_sapling_transaction() -> (NetworkUpgrade, Transaction) {
    let selected = mainnet_sapling_transactions_with_spends()
        .into_iter()
        .find(|(_, tx)| {
            matches!(tx, Transaction::V5 { .. })
                && tx.joinsplit_count() == 0
                && tx.orchard_shielded_data().is_none()
        })
        .expect("the mainnet test blocks must contain a V5 Sapling-only transaction with spends");

    assert_cache_fixture_is_unshared(&selected.1);

    selected
}

/// Returns every mainnet test transaction with Sapling spends and no transparent inputs, with the
/// network upgrade each one was mined under.
fn mainnet_sapling_transactions_with_spends() -> Vec<(NetworkUpgrade, Transaction)> {
    test_transactions(&Network::Mainnet)
        .filter(|(_, tx)| tx.sapling_spends_per_anchor().next().is_some() && tx.inputs().is_empty())
        .map(|(height, tx)| {
            (
                NetworkUpgrade::current(&Network::Mainnet, height),
                tx.as_ref().clone(),
            )
        })
        .collect()
}

/// Asserts that no other test verifies `fixture` successfully, so its cache entry is cold.
///
/// The other tests that put a real Sapling transaction through the verifier and expect it to pass
/// select with `.rev()`, so they all share one fixture: the last transaction with Sapling spends
/// and no transparent inputs. A cache test whose fixture is that transaction would depend on test
/// order for its cold-cache precondition.
fn assert_cache_fixture_is_unshared(fixture: &Transaction) {
    let shared = mainnet_sapling_transactions_with_spends()
        .pop()
        .expect("the mainnet test blocks contain Sapling transactions with spends");

    assert_ne!(
        fixture.hash(),
        shared.1.hash(),
        "the cache fixture must not be the transaction the other Sapling tests verify, or its \
         cache entry would not be cold when this test starts"
    );
}

/// Returns the Sapling verification item the transaction verifier builds for `tx` at
/// `network_upgrade`.
///
/// Mirrors `Verifier::verify_v4_transaction`: the bundle and the sighash come from one sighasher
/// over an empty set of previous outputs, which is correct only because
/// [`cacheable_mainnet_sapling_transaction`] has no transparent inputs.
fn sapling_item(tx: &Transaction, network_upgrade: NetworkUpgrade) -> primitives::sapling::Item {
    let sighasher = tx
        .sighasher(network_upgrade, Arc::new(Vec::new()), &[])
        .expect("a mainnet Sapling transaction has a sighasher at its own network upgrade");
    let bundle = sighasher
        .sapling_bundle()
        .expect("the transaction was selected for having a Sapling bundle");

    primitives::sapling::Item::new(
        bundle,
        sighasher.sighash(HashType::ALL, None),
        tx.unmined_id(),
    )
}

/// Returns `tx`'s V4 Sapling shielded data for mutation.
fn sapling_shielded_data_for_mutation(
    tx: &mut Transaction,
) -> &mut sapling::ShieldedData<sapling::PerSpendAnchor> {
    let Transaction::V4 {
        sapling_shielded_data: Some(shielded_data),
        ..
    } = tx
    else {
        panic!("the transaction was selected for being a V4 transaction with Sapling data")
    };

    shielded_data
}

/// Applies `mutate` to the first Sapling spend of `tx`.
fn mutate_first_sapling_spend(
    tx: &mut Transaction,
    mutate: impl FnOnce(&mut sapling::Spend<sapling::PerSpendAnchor>),
) {
    let sapling::TransferData::SpendsAndMaybeOutputs { spends, .. } =
        &mut sapling_shielded_data_for_mutation(tx).transfers
    else {
        panic!("the transaction was selected for having Sapling spends")
    };

    let mut spends_vec = spends.as_slice().to_vec();
    mutate(&mut spends_vec[0]);
    *spends = AtLeastOne::from_vec(spends_vec).expect("replacing a field keeps at least one spend");
}

/// Mutations that must each force a fresh Sapling verification.
///
/// Every one is a single bit flip in authorizing data, so the mutated transaction still passes
/// the structural checks that run before verification — including the not-small-order check on
/// `cv` and `epk`, which neither proofs nor signatures are part of.
///
/// All three are inside a v1-v4 transaction ID, which is the hash of the whole serialized
/// transaction. That is why a Sapling bundle in a V4 transaction can be cached at all: it has no
/// witnessed transaction ID, and its txid is what commits to its authorizing data.
const SAPLING_CACHE_KEY_MUTATIONS: &[(&str, fn(&mut Transaction))] = &[
    ("spend proof", |tx| {
        mutate_first_sapling_spend(tx, |spend| spend.zkproof.0[0] ^= 1);
    }),
    ("spend authorization signature", |tx| {
        mutate_first_sapling_spend(tx, |spend| {
            let mut bytes = <[u8; 64]>::from(spend.spend_auth_sig);
            bytes[0] ^= 1;
            spend.spend_auth_sig = bytes.into();
        });
    }),
    ("output proof", |tx| {
        let sapling::TransferData::SpendsAndMaybeOutputs { maybe_outputs, .. } =
            &mut sapling_shielded_data_for_mutation(tx).transfers
        else {
            panic!("the transaction was selected for having Sapling spends")
        };

        maybe_outputs
            .first_mut()
            .expect("the fixture has Sapling outputs")
            .zkproof
            .0[0] ^= 1;
    }),
    ("binding signature", |tx| {
        let data = sapling_shielded_data_for_mutation(tx);
        let mut bytes = <[u8; 64]>::from(data.binding_sig);
        bytes[0] ^= 1;
        data.binding_sig = bytes.into();
    }),
];

/// The Sapling bundle cache, exercised end to end through the transaction verifier.
///
/// This is the Sapling counterpart of
/// [`the_halo2_cache_is_reused_only_for_the_transaction_that_earned_it`], and it is one test for
/// the same reason: all three claims need the same transaction and a cold cache for it.
///
/// It also covers what Sapling does not share with Orchard. Its fixture is a V4 transaction,
/// which has no witnessed transaction ID, so its cache key is built from the legacy transaction
/// ID instead — and these mutations are the evidence that the legacy ID commits to the
/// authorizing data the witnessed ID's digest would have covered.
///
/// The three claims, in order:
///
///   1. a mempool verification records the bundle, and the block that mines the same transaction
///      is answered from that record instead of verifying the bundle again;
///   2. the record does not carry the transaction past the height-dependent checks: the block one
///      height past its expiry is still rejected;
///   3. a transaction with any verification input mutated never inherits the record.
#[test]
fn the_sapling_cache_is_reused_only_for_the_transaction_that_earned_it() {
    let _init_guard = zakura_test::init();

    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let (mut verifier, state) = cache_test_verifier();

        let (network_upgrade, tx) = cacheable_mainnet_sapling_transaction();
        let expiry_height = tx
            .expiry_height()
            .expect("the fixture is an Overwinter-onward transaction with an expiry height");
        assert_eq!(
            NetworkUpgrade::current(&Network::Mainnet, expiry_height),
            network_upgrade,
            "the expiry height must be in the same upgrade as the block that mined the fixture, \
             or its V4 sighash would commit to a different branch id"
        );

        let item = sapling_item(&tx, network_upgrade);
        assert_eq!(
            primitives::sapling::inner_calls_for(&item),
            0,
            "this transaction's bundle must not have been verified before this test"
        );

        // 1. Chain eligibility must succeed before the mempool can dispatch proof verification.
        mempool_precheck::check_chain_gate(&mut verifier, &state, &tx, network_upgrade).await;

        assert_eq!(
            primitives::sapling::inner_calls_for(&item),
            1,
            "the mempool verification must reach the inner Sapling verifier"
        );

        mempool_precheck::check_block_skips_chain_gate(&tx, expiry_height).await;

        assert_eq!(
            primitives::sapling::inner_calls_for(&item),
            1,
            "the block verification must be answered from the cache"
        );

        // 2. The cached bundle does not carry the transaction past the expiry check.
        let too_late =
            (expiry_height + 1).expect("a mainnet expiry height is far below the maximum");
        let error = verify(&mut verifier, block_request(&tx, too_late))
            .await
            .expect_err("a transaction mined past its expiry height must be rejected");

        assert_eq!(
            error,
            TransactionError::ExpiredTransaction {
                expiry_height,
                block_height: too_late,
                transaction_hash: tx.hash(),
            },
            "the rejection must be the expiry rule, not some other failure"
        );

        // 3. No mutated transaction inherits the cached result.
        for (mutated_field, mutate) in SAPLING_CACHE_KEY_MUTATIONS {
            let mut mutated_tx = tx.clone();
            mutate(&mut mutated_tx);
            let mutated_item = sapling_item(&mutated_tx, network_upgrade);

            // A collision here would already be the failure: the mutation would inherit the
            // valid transaction's result instead of being verified.
            assert_eq!(
                primitives::sapling::inner_calls_for(&mutated_item),
                0,
                "the {mutated_field} mutation must get a different cache key"
            );

            let Err(error) = verify(&mut verifier, block_request(&mutated_tx, expiry_height)).await
            else {
                panic!("a transaction with a mutated {mutated_field} must be rejected");
            };

            assert_eq!(
                error,
                TransactionError::SaplingVerificationFailed,
                "the {mutated_field} twin must fail Sapling verification"
            );

            assert_eq!(
                primitives::sapling::inner_calls_for(&mutated_item),
                1,
                "the {mutated_field} mutation must reach the inner Sapling verifier"
            );

            respond_to_nullifier_and_anchor_check(&state);
            let error = verify(
                &mut verifier,
                Request::Mempool {
                    transaction: mutated_tx.into(),
                    height: expiry_height,
                },
            )
            .await
            .expect_err("passing chain checks must not accept invalid Sapling authorization");
            assert_eq!(error, TransactionError::SaplingVerificationFailed);
        }
    });
}

/// The Sapling cache over a V5 transaction, whose key uses a witnessed transaction ID.
///
/// [`the_sapling_cache_is_reused_only_for_the_transaction_that_earned_it`] drives a V4
/// transaction, whose legacy ID hashes the whole serialization. A V5 transaction is the other
/// half of the key: its txid deliberately excludes proofs and signatures, and only the ZIP 244
/// authorizing-data digest in its `WtxId` covers them. So this is the end-to-end check that the
/// digest is really in the key — the shape of CVE-2026-34377, where a txid-keyed cache would
/// answer a corrupted twin with the valid transaction's result.
///
/// Block requests only: no V5 Sapling transaction in the test vectors pays the conventional fee,
/// so the mempool would reject this one on ZIP-317 policy before ever reaching verification. The
/// mempool-to-block path is covered by the V4 test; what is specific here is the key.
#[test]
fn the_sapling_cache_distinguishes_a_v5_transaction_from_its_corrupted_twin() {
    let _init_guard = zakura_test::init();

    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let (mut verifier, _state) = cache_test_verifier();

        let (network_upgrade, tx) = cacheable_mainnet_v5_sapling_transaction();
        let height = NetworkUpgrade::Nu5
            .activation_height(&Network::Mainnet)
            .expect("NU5 has an activation height on Mainnet");
        let height = tx
            .expiry_height()
            .filter(|expiry| NetworkUpgrade::current(&Network::Mainnet, *expiry) == network_upgrade)
            .unwrap_or(height);

        let item = sapling_item(&tx, network_upgrade);
        assert_eq!(
            primitives::sapling::inner_calls_for(&item),
            0,
            "this transaction's bundle must not have been verified before this test"
        );

        verify(&mut verifier, block_request(&tx, height))
            .await
            .expect("a real mainnet V5 Sapling transaction must verify in a block");
        assert_eq!(
            primitives::sapling::inner_calls_for(&item),
            1,
            "the first verification must reach the inner Sapling verifier"
        );

        verify(&mut verifier, block_request(&tx, height))
            .await
            .expect("the same transaction must verify again");
        assert_eq!(
            primitives::sapling::inner_calls_for(&item),
            1,
            "the second verification must be answered from the cache"
        );

        // Corrupt only authorizing data, which leaves the V5 txid untouched.
        let mut corrupted = tx.clone();
        let sapling::TransferData::SpendsAndMaybeOutputs { spends, .. } =
            &mut v5_sapling_shielded_data_for_mutation(&mut corrupted).transfers
        else {
            panic!("the transaction was selected for having Sapling spends")
        };
        let mut spends_vec = spends.as_slice().to_vec();
        let mut spend_auth_sig = <[u8; 64]>::from(spends_vec[0].spend_auth_sig);
        spend_auth_sig[0] ^= 1;
        spends_vec[0].spend_auth_sig = spend_auth_sig.into();
        *spends =
            AtLeastOne::from_vec(spends_vec).expect("replacing a field keeps at least one spend");

        assert_eq!(
            tx.hash(),
            corrupted.hash(),
            "the corruption must leave the V5 txid unchanged, or this test proves nothing"
        );

        let corrupted_item = sapling_item(&corrupted, network_upgrade);
        assert_eq!(
            primitives::sapling::inner_calls_for(&corrupted_item),
            0,
            "the corrupted twin must get a different cache key"
        );

        let error = verify(&mut verifier, block_request(&corrupted, height))
            .await
            .expect_err(
                "a transaction with a corrupted spend authorization signature must be rejected",
            );
        assert_eq!(
            error,
            TransactionError::SaplingVerificationFailed,
            "the corrupted twin must fail Sapling verification"
        );
        assert_eq!(
            primitives::sapling::inner_calls_for(&corrupted_item),
            1,
            "the corrupted twin must reach the inner Sapling verifier"
        );
    });
}

/// Returns `tx`'s V5 Sapling shielded data for mutation.
fn v5_sapling_shielded_data_for_mutation(
    tx: &mut Transaction,
) -> &mut sapling::ShieldedData<sapling::SharedAnchor> {
    let Transaction::V5 {
        sapling_shielded_data: Some(shielded_data),
        ..
    } = tx
    else {
        panic!("the transaction was selected for being a V5 transaction with Sapling data")
    };

    shielded_data
}

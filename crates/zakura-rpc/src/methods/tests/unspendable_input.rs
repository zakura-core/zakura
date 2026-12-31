//! How long `sendrawtransaction` callers wait when a transparent input can't be spent.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{sync::oneshot, time::Instant};
use tower::{service_fn, BoxError};

use zakura_chain::{
    block::Height,
    chain_sync_status::MockSyncStatus,
    chain_tip::NoChainTip,
    parameters::{Network, NetworkUpgrade},
    serialization::ZcashSerialize,
    transaction::{
        v7::{V7Fields, ValueDeltas},
        LockTime, Transaction, UnminedTx,
    },
    transparent::{
        Input, OutPoint, Output, PqInput, PqLock, PqOutput, PqParameters, PqSighashVariant, Script,
        Utxo,
    },
};
use zakura_network::address_book_peers::MockAddressBookPeers;
use zakura_node_services::mempool;
use zakura_state::{ReadRequest, ReadResponse};

use crate::{
    methods::{
        unspendable_input::{MAX_SPENT_LOOKUPS, SPENT_LOOKUP_TIMEOUT},
        RpcServer,
    },
    server::{error::LegacyCode, jsonrpc::ErrorObject},
    tests::test_rpc::TestRpcImpl,
};

/// How long the test's mempool waits for a missing parent before it rejects the child.
const MEMPOOL_PARENT_WAIT: Duration = Duration::from_secs(60);

/// The test mempool's own rejection.
const MEMPOOL_REJECTION: &str = "the mempool's own answer";

/// What the test's state and mempool services answer from.
#[derive(Default)]
struct Node {
    mined: Vec<Transaction>,
    spent: HashSet<OutPoint>,
    pooled: Vec<Transaction>,
    /// Move the pooled parent into a block just before answering the pool lookup.
    mine_before_pool_lookup: bool,
    remove_parent_during_lookup: bool,
    /// Added to `mined` by the first lookup of an unspent output, as a new block does.
    mined_during_lookup: Option<Transaction>,
    state_fails: bool,
    state_stalls: bool,
    /// Whether the last sent transaction went to the RPC retry queue.
    retried: bool,
    /// The pool must know that a reset cannot restart an unchecked payment.
    unchecked: bool,
    /// Answers the transaction that waits in the mempool.
    verdict: Option<oneshot::Sender<Result<(), BoxError>>>,
}

type SharedNode = Arc<Mutex<Node>>;

/// Which kind of input spends the parent's output. Both kinds of coin share one UTXO set.
#[derive(Copy, Clone, Debug)]
enum InputKind {
    Legacy,
    Pq,
}

/// A transaction with one output that spends `parent` with a legacy input.
fn spend(parent: OutPoint) -> Transaction {
    Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![Input::PrevOut {
            outpoint: parent,
            unlock_script: Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![Output::new(
            1_000.try_into().expect("a valid amount"),
            Script::new(&[]),
        )],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    }
}

/// A transaction that spends `parent` with a PQ input.
fn pq_spend(parent: OutPoint) -> Transaction {
    Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas::default(),
            coinbase: None,
            pq_inputs: vec![PqInput {
                outpoint: parent,
                sequence: u32::MAX,
                unlock_script: Script::new(&[]),
            }],
            pq_sighash_variant: PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    }
}

/// A parent, and a child that spends the parent's output with an input of `kind`.
fn parent_and_child(kind: InputKind) -> (Transaction, Transaction) {
    let parent = spend(OutPoint {
        hash: [7; 32].into(),
        index: 0,
    });
    let child = match kind {
        InputKind::Legacy => spend(first_output(&parent)),
        InputKind::Pq => pq_spend(first_output(&parent)),
    };
    (parent, child)
}

fn first_output(transaction: &Transaction) -> OutPoint {
    OutPoint {
        hash: transaction.hash(),
        index: 0,
    }
}

fn answer_mempool(node: &SharedNode, request: mempool::Request) -> mempool::Response {
    match request {
        mempool::Request::Queue(items) => {
            node.lock().unwrap().unchecked = matches!(items[0], mempool::Gossip::RpcUnchecked(_));
            let wait = items[0].rpc_timeout().unwrap_or(MEMPOOL_PARENT_WAIT);
            let (verdict, receiver) = oneshot::channel();
            node.lock().unwrap().verdict = Some(verdict);
            let node = node.clone();
            tokio::spawn(async move {
                tokio::time::sleep(wait).await;
                if let Some(verdict) = node.lock().unwrap().verdict.take() {
                    let _ = verdict.send(Err(MEMPOOL_REJECTION.into()));
                }
            });
            mempool::Response::Queued(vec![Ok(receiver)])
        }
        mempool::Request::TransactionsByMinedId(ids) => {
            let mut node = node.lock().unwrap();
            if node.mine_before_pool_lookup {
                let parent = node.pooled.pop().expect("a parent to mine");
                node.mined.push(parent);
            }
            mempool::Response::Transactions(
                node.pooled
                    .iter()
                    .filter(|transaction| ids.contains(&transaction.hash()))
                    .cloned()
                    .map(UnminedTx::from)
                    .collect(),
            )
        }
        request => panic!("unexpected mempool request: {request:?}"),
    }
}

fn answer_state(node: &SharedNode, request: ReadRequest) -> Result<ReadResponse, BoxError> {
    let mut node = node.lock().unwrap();
    if node.state_fails {
        return Err("the state is unavailable".into());
    }
    Ok(match request {
        ReadRequest::MinedTransactionIds(ids) => ReadResponse::MinedTransactionIds(
            node.mined
                .iter()
                .map(Transaction::hash)
                .filter(|id| ids.contains(id))
                .collect(),
        ),
        ReadRequest::UnspentBestChainUtxo(outpoint) => {
            if node.remove_parent_during_lookup {
                node.mined.retain(|tx| tx.hash() != outpoint.hash);
            }
            if let Some(transaction) = node.mined_during_lookup.take() {
                node.spent.extend(transaction.spent_outpoints());
                node.mined.push(transaction);
            }
            let utxo = node
                .mined
                .iter()
                .filter(|_| !node.spent.contains(&outpoint))
                .find(|transaction| transaction.hash() == outpoint.hash)
                .map(|transaction| Utxo::new(transaction.outputs()[0].clone(), Height(1), false));
            ReadResponse::UnspentBestChainUtxo(utxo)
        }
        request => panic!("unexpected state request: {request:?}"),
    })
}

/// Sends `transaction` by RPC, and returns the answer and how long it took.
async fn send(node: &SharedNode, transaction: &Transaction) -> (Result<(), ErrorObject>, Duration) {
    let mempool = service_fn({
        let node = node.clone();
        move |request| {
            let response = answer_mempool(&node, request);
            async move { Ok::<_, BoxError>(response) }
        }
    });
    let read_state = service_fn({
        let node = node.clone();
        move |request| {
            let node = node.clone();
            async move {
                let stalled = node.lock().unwrap().state_stalls;
                if stalled {
                    return std::future::pending().await;
                }
                answer_state(&node, request)
            }
        }
    });
    let (_last_log, last_log) = tokio::sync::watch::channel(None);
    let (rpc, _queue) = TestRpcImpl::new_for_tests(
        Network::Mainnet,
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        mempool,
        service_fn(|_: zakura_state::Request| async { Err(BoxError::from("unused")) }),
        read_state,
        service_fn(|_: zakura_consensus::Request| async { Err(BoxError::from("unused")) }),
        MockSyncStatus::default(),
        NoChainTip,
        MockAddressBookPeers::default(),
        last_log,
        None,
    );

    let bytes = transaction
        .zcash_serialize_to_vec()
        .expect("the test transaction serializes");
    let mut retries = rpc.queue_sender.subscribe();
    let started = Instant::now();
    let answer = rpc.send_raw_transaction(hex::encode(bytes), None).await;
    let elapsed = started.elapsed();
    node.lock().unwrap().retried = retries.try_recv().is_ok();
    (answer.map(|_| ()), elapsed)
}

/// Checks that `answer` has zcashd's error code for an invalid transaction, and `reason`.
#[track_caller]
fn assert_rejected(answer: Result<(), ErrorObject>, reason: &str) {
    let error = answer.expect_err("the transaction is rejected");
    assert_eq!(error.code(), i32::from(LegacyCode::Verify));
    assert!(error.message().contains(reason), "{error}");
}

#[tokio::test(start_paused = true)]
async fn spent_input_is_rejected_before_the_mempool_sees_it() {
    for kind in [InputKind::Legacy, InputKind::Pq] {
        let (parent, child) = parent_and_child(kind);
        let node = SharedNode::default();
        node.lock().unwrap().spent.insert(first_output(&parent));
        node.lock().unwrap().mined.push(parent);

        let (answer, elapsed) = send(&node, &child).await;
        assert_rejected(
            answer,
            "a transparent input is already spent in the best chain",
        );
        assert_eq!(elapsed, Duration::ZERO, "{kind:?}");
        let node = node.lock().unwrap();
        assert!(node.verdict.is_none(), "{kind:?}: takes no mempool slot");
        assert!(!node.retried, "{kind:?}: takes no retry queue slot");
    }
}

#[tokio::test(start_paused = true)]
async fn unknown_input_waits_for_mempool_verdict() {
    for kind in [InputKind::Legacy, InputKind::Pq] {
        let (_parent, child) = parent_and_child(kind);
        let node = SharedNode::default();

        let (answer, elapsed) = send(&node, &child).await;
        assert_rejected(answer, MEMPOOL_REJECTION);
        assert_eq!(elapsed, Duration::from_secs(7), "{kind:?}");
        assert!(
            !node.lock().unwrap().retried,
            "{kind:?}: no replay after cancellation"
        );
    }
}

/// A mined parent's unspent output doesn't hide another input that is spent or unknown.
#[tokio::test(start_paused = true)]
async fn every_input_is_checked() {
    let (parent, child) = parent_and_child(InputKind::Legacy);
    let unknown = spend(OutPoint {
        hash: [8; 32].into(),
        index: 0,
    });
    let mut both = child.clone();
    if let Transaction::V5 { inputs, .. } = &mut both {
        inputs.extend_from_slice(unknown.inputs());
    }

    let node = SharedNode::default();
    node.lock().unwrap().mined.push(parent.clone());
    let (answer, elapsed) = send(&node, &both).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
    assert_eq!(elapsed, Duration::from_secs(7));

    node.lock().unwrap().spent.insert(first_output(&parent));
    let (answer, elapsed) = send(&node, &both).await;
    assert_rejected(
        answer,
        "a transparent input is already spent in the best chain",
    );
    assert_eq!(elapsed, Duration::ZERO);
}

/// The lookups before the mempool's own limits are bounded.
#[tokio::test(start_paused = true)]
async fn spent_input_among_too_many_is_left_to_the_mempool() {
    let (parent, mut child) = parent_and_child(InputKind::Legacy);
    if let Transaction::V5 { inputs, .. } = &mut child {
        *inputs = vec![inputs[0].clone(); MAX_SPENT_LOOKUPS + 1];
    }
    let node = SharedNode::default();
    node.lock().unwrap().spent.insert(first_output(&parent));
    node.lock().unwrap().mined.push(parent);

    let (answer, elapsed) = send(&node, &child).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
    assert_eq!(elapsed, MEMPOOL_PARENT_WAIT);
    assert!(node.lock().unwrap().unchecked);
    assert!(!node.lock().unwrap().retried);
}

/// The parent arrives after the previous five-second cutoff.
#[tokio::test(start_paused = true)]
async fn child_of_an_arriving_parent_is_accepted() {
    for parent_is_mined in [false, true] {
        let (parent, child) = parent_and_child(InputKind::Legacy);
        let node = SharedNode::default();
        let arrives_at = Duration::from_secs(6);
        let verified_at = Duration::from_millis(6500);
        tokio::spawn({
            let node = node.clone();
            async move {
                tokio::time::sleep(arrives_at).await;
                {
                    let mut node = node.lock().unwrap();
                    if parent_is_mined {
                        node.mined.push(parent);
                    } else {
                        node.pooled.push(parent);
                    }
                }
                tokio::time::sleep(verified_at - arrives_at).await;
                let verdict = node.lock().unwrap().verdict.take();
                let _ = verdict.expect("the child is queued").send(Ok(()));
            }
        });

        let (answer, elapsed) = send(&node, &child).await;
        assert_eq!(answer, Ok(()), "parent_is_mined: {parent_is_mined}");
        assert_eq!(elapsed, verified_at);
        assert!(
            node.lock().unwrap().retried,
            "accepted payments can be retried"
        );
    }
}

/// A known parent cannot gain outputs by being mined. Reject an impossible
/// index even if another input is valid or still waiting for its parent.
#[tokio::test(start_paused = true)]
async fn pooled_parent_missing_output_never_enters_either_queue() {
    let (parent, valid) = parent_and_child(InputKind::Legacy);
    let invalid = spend(OutPoint {
        hash: parent.hash(),
        index: 1,
    });
    let unknown = spend(OutPoint {
        hash: [8; 32].into(),
        index: 0,
    });
    let node = SharedNode::default();
    node.lock().unwrap().pooled.push(parent);
    for other in [None, Some(valid), Some(unknown)] {
        let mut child = invalid.clone();
        if let (Some(other), Transaction::V5 { inputs, .. }) = (other, &mut child) {
            inputs.insert(0, other.inputs()[0].clone());
        }
        let (answer, elapsed) = send(&node, &child).await;
        assert_rejected(answer, "output never existed");
        assert_eq!(elapsed, Duration::ZERO);
        let state = node.lock().unwrap();
        assert!(state.verdict.is_none());
        assert!(!state.retried);
    }
}

/// PQ transparent output indices start after the parent's legacy outputs.
#[tokio::test(start_paused = true)]
async fn pooled_parent_indexes_pq_outputs_after_legacy_outputs() {
    let (legacy, mut parent) = parent_and_child(InputKind::Pq);
    if let Transaction::V7 {
        outputs, v7_fields, ..
    } = &mut parent
    {
        outputs.push(legacy.outputs()[0].clone());
        v7_fields.pq_outputs.push(PqOutput {
            value: 1_000.try_into().unwrap(),
            lock: PqLock {
                parameters: PqParameters::Bonsai,
                commitment: [42; 32],
            },
        });
    }
    let hash = parent.hash();
    let node = SharedNode::default();
    node.lock().unwrap().pooled.push(parent);
    for index in [2, u32::MAX] {
        let (answer, elapsed) = send(&node, &pq_spend(OutPoint { hash, index })).await;
        assert_rejected(answer, "output never existed");
        assert_eq!(elapsed, Duration::ZERO);
        assert!(!node.lock().unwrap().retried);
    }
    let (answer, elapsed) = send(&node, &pq_spend(OutPoint { hash, index: 1 })).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
    assert_eq!(elapsed, MEMPOOL_PARENT_WAIT);
    assert!(node.lock().unwrap().retried);
}

/// A known parent should not shorten the time allowed for verification.
#[tokio::test(start_paused = true)]
async fn parent_already_in_the_pool_keeps_normal_admission() {
    let (parent, child) = parent_and_child(InputKind::Legacy);
    let node = SharedNode::default();
    node.lock().unwrap().pooled.push(parent);
    let (answer, elapsed) = send(&node, &child).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
    assert_eq!(elapsed, MEMPOOL_PARENT_WAIT);
    assert!(node.lock().unwrap().retried);
}

#[tokio::test(start_paused = true)]
async fn parent_mined_between_lookups_uses_the_new_chain_state() {
    let (parent, child) = parent_and_child(InputKind::Legacy);
    for spent in [false, true] {
        let node = SharedNode::default();
        {
            let mut state = node.lock().unwrap();
            state.pooled.push(parent.clone());
            state.mine_before_pool_lookup = true;
            if spent {
                state.spent.insert(first_output(&parent));
            }
        }
        let (answer, elapsed) = send(&node, &child).await;
        if spent {
            assert_rejected(answer, "already spent");
            assert_eq!(elapsed, Duration::ZERO);
            assert!(!node.lock().unwrap().retried);
        } else {
            assert_rejected(answer, MEMPOOL_REJECTION);
            assert_eq!(elapsed, MEMPOOL_PARENT_WAIT);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn newly_mined_parent_does_not_hide_another_missing_parent() {
    let (parent, mut child) = parent_and_child(InputKind::Legacy);
    let missing = spend(OutPoint {
        hash: [8; 32].into(),
        index: 0,
    });
    if let Transaction::V5 { inputs, .. } = &mut child {
        inputs.extend_from_slice(missing.inputs());
    }
    let node = SharedNode::default();
    node.lock().unwrap().pooled.push(parent);
    node.lock().unwrap().mine_before_pool_lookup = true;
    let (answer, elapsed) = send(&node, &child).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
    assert_eq!(elapsed, Duration::from_secs(7));
    assert!(!node.lock().unwrap().retried);
}

#[tokio::test(start_paused = true)]
async fn parent_removed_during_lookup_does_not_schedule_a_rejected_child() {
    let (parent, child) = parent_and_child(InputKind::Legacy);
    let node = SharedNode::default();
    node.lock().unwrap().mined.push(parent);
    node.lock().unwrap().remove_parent_during_lookup = true;
    let (answer, elapsed) = send(&node, &child).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
    assert_eq!(elapsed, MEMPOOL_PARENT_WAIT);
    assert!(node.lock().unwrap().unchecked);
    assert!(!node.lock().unwrap().retried);
}

/// If a block mines the sent transaction while its inputs are looked up, it spent them itself.
#[tokio::test(start_paused = true)]
async fn input_spent_by_the_sent_transaction_is_left_to_the_mempool() {
    let (parent, child) = parent_and_child(InputKind::Legacy);
    let node = SharedNode::default();
    node.lock().unwrap().mined.push(parent);
    node.lock().unwrap().mined_during_lookup = Some(child.clone());

    let (answer, _elapsed) = send(&node, &child).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
}

#[tokio::test(start_paused = true)]
async fn failed_lookups_are_left_to_the_mempool() {
    let (_parent, child) = parent_and_child(InputKind::Legacy);
    let node = SharedNode::default();
    node.lock().unwrap().state_fails = true;

    let (answer, elapsed) = send(&node, &child).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
    assert_eq!(elapsed, MEMPOOL_PARENT_WAIT);
    assert!(node.lock().unwrap().unchecked);
    assert!(!node.lock().unwrap().retried);
}

#[tokio::test(start_paused = true)]
async fn timed_out_lookup_does_not_replay_a_rejected_payment() {
    let (_, child) = parent_and_child(InputKind::Pq);
    let node = SharedNode::default();
    node.lock().unwrap().state_stalls = true;
    let (answer, elapsed) = send(&node, &child).await;
    assert_rejected(answer, MEMPOOL_REJECTION);
    assert_eq!(elapsed, SPENT_LOOKUP_TIMEOUT + MEMPOOL_PARENT_WAIT);
    assert!(node.lock().unwrap().unchecked);
    assert!(!node.lock().unwrap().retried);
}

#[tokio::test(start_paused = true)]
async fn stalled_state_does_not_block_submission() {
    let (_, child) = parent_and_child(InputKind::Legacy);
    let node = SharedNode::default();
    node.lock().unwrap().state_stalls = true;
    let (answer, elapsed) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(send(&node, &child), async {
            tokio::time::sleep(SPENT_LOOKUP_TIMEOUT + Duration::from_millis(1)).await;
            node.lock()
                .unwrap()
                .verdict
                .take()
                .expect("submitted after deadline")
                .send(Ok(()))
                .unwrap();
        })
        .0
    })
    .await
    .unwrap();
    assert_eq!(answer, Ok(()));
    assert_eq!(elapsed, SPENT_LOOKUP_TIMEOUT + Duration::from_millis(1));
    assert!(node.lock().unwrap().retried);
}

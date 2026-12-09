//! Loading the coins that post-quantum (PQ) inputs spend: like legacy coins, they are looked
//! up several at a time, and the result is the same as one lookup after another.

use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use tower::{service_fn, timeout::Timeout};
use zakura_chain::{
    amount::Amount,
    block::Height,
    parameters::NetworkUpgrade,
    transaction::{v7::V7Fields, Hash, LockTime, Transaction},
    transparent::{self, OutPoint, Output, PqInput, PqOutput, Script, Utxo},
};
use zakura_node_services::mempool;
use zakura_test::mock_service::{MockService, PanicAssertion};

use crate::{
    error::TransactionError,
    transaction::{Request, Verifier},
    BoxError,
};

/// What the state answers for one coin.
#[derive(Clone, Copy)]
enum Coin {
    /// A PQ coin whose value is its input index.
    Pq,
    /// A legacy coin.
    Legacy,
    /// No such unspent coin: a block lookup never answers, a mempool lookup answers none.
    Missing,
    /// The state fails the lookup.
    Fails,
}

const INPUTS: usize = 4;

fn coin_outpoint(index: usize) -> OutPoint {
    OutPoint {
        hash: Hash([u8::try_from(index).unwrap() + 1; 32]),
        index: 0,
    }
}

fn pq_coin(index: usize) -> Utxo {
    Utxo::new_pq(
        PqOutput {
            value: Amount::try_from(i64::try_from(index).unwrap()).unwrap(),
            lock: transparent::PqLock {
                parameters: transparent::PqParameters::Bonsai,
                commitment: [7; 32],
            },
        },
        Height(1),
        false,
    )
}

fn spender() -> Arc<Transaction> {
    Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_inputs: (0..INPUTS)
                .map(|index| PqInput {
                    outpoint: coin_outpoint(index),
                    sequence: u32::MAX,
                    unlock_script: Script::new(&[0x51]),
                })
                .collect(),
            ..V7Fields::default()
        }),
    })
}

/// Loads the values of the PQ coins a four-input spender spends, for a mempool request when
/// `mempool` is true and a block request otherwise. The state answers later inputs first.
/// For the block request, the first input's coin comes from the parent block, so the state is
/// not asked for it.
async fn spent_pq_coins(
    coins: [Coin; INPUTS],
    mempool: bool,
) -> Result<Vec<u64>, TransactionError> {
    let state = service_fn(move |request| {
        let (outpoint, mempool_request) = match request {
            zakura_state::Request::AwaitUtxo(outpoint) => (outpoint, false),
            zakura_state::Request::UnspentBestChainUtxo(outpoint) => (outpoint, true),
            request => panic!("unexpected state request: {request:?}"),
        };
        assert_eq!(mempool_request, mempool, "the request matches the path");
        let index = (0..INPUTS)
            .find(|&index| coin_outpoint(index) == outpoint)
            .expect("the state is asked only for the spender's coins");
        assert!(
            mempool || index != 0,
            "a coin the block holds is not looked up"
        );
        let coin = coins[index];
        async move {
            tokio::time::sleep(Duration::from_millis(10 * (INPUTS - index) as u64)).await;
            let utxo = match coin {
                Coin::Pq => Some(pq_coin(index)),
                Coin::Legacy => Some(Utxo::new(
                    Output::new(Amount::try_from(1).unwrap(), Script::new(&[0x51])),
                    Height(1),
                    false,
                )),
                Coin::Missing if mempool => None,
                Coin::Missing => std::future::pending().await,
                Coin::Fails => {
                    return Err::<_, BoxError>(
                        TransactionError::StateUnavailable(format!("input {index}")).into(),
                    )
                }
            };
            Ok(if mempool {
                zakura_state::Response::UnspentBestChainUtxo(utxo)
            } else {
                zakura_state::Response::Utxo(utxo.expect("a block lookup answers only with a coin"))
            })
        }
    });

    let transaction = spender();
    let request = if mempool {
        Request::Mempool {
            transaction: (*transaction).clone().into(),
            height: Height(2),
        }
    } else {
        Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: transaction.clone().into(),
            known_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::default(),
            parent_utxos: Arc::new(HashMap::from([(coin_outpoint(0), pq_coin(0))])),
            height: Height(2),
            time: DateTime::<Utc>::MAX_UTC,
        }
    };
    let transaction = request.transaction();
    let (_, _, spent_pq_outputs, _) = Verifier::<
        _,
        MockService<mempool::Request, mempool::Response, PanicAssertion>,
    >::spent_utxos(
        transaction,
        request,
        Timeout::new(state, Duration::from_secs(60)),
        None,
    )
    .await?;
    Ok(spent_pq_outputs
        .into_iter()
        .map(|coin| u64::from(coin.value))
        .collect())
}

#[tokio::test(start_paused = true)]
async fn pq_coins_come_back_in_input_order_with_the_first_failing_input_reported() {
    let _init_guard = zakura_test::init();
    use Coin::*;

    for mempool in [false, true] {
        assert_eq!(
            spent_pq_coins([Pq, Pq, Pq, Pq], mempool).await,
            Ok(vec![0, 1, 2, 3]),
            "coins stay in input order although later lookups finish first",
        );
    }

    // Input 1 fails after input 3 has already failed, and still names the result.
    assert_eq!(
        spent_pq_coins([Pq, Legacy, Pq, Fails], false).await,
        Err(TransactionError::PqInputSpendsLegacyCoin { pq_input_index: 1 }),
    );
    assert_eq!(
        spent_pq_coins([Pq, Missing, Legacy, Pq], false).await,
        Err(TransactionError::TransparentInputNotFound),
        "a block lookup that never answers times out",
    );
    assert_eq!(
        spent_pq_coins([Pq, Pq, Fails, Legacy], false).await,
        Err(TransactionError::StateUnavailable("input 2".to_string())),
    );

    assert_eq!(
        spent_pq_coins([Pq, Missing, Fails, Legacy], true).await,
        Err(TransactionError::TransparentInputNotFound),
    );
    assert!(matches!(
        spent_pq_coins([Pq, Fails, Missing, Legacy], true).await,
        Err(TransactionError::StateUnavailable(message)) if message.contains("input 1"),
    ));
    assert_eq!(
        spent_pq_coins([Legacy, Pq, Missing, Fails], true).await,
        Err(TransactionError::PqInputSpendsLegacyCoin { pq_input_index: 0 }),
    );
}

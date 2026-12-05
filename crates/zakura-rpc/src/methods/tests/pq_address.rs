//! Tests for post-quantum (PQ) addresses in `getaddressutxos`, `getaddresstxids` and
//! `getaddressbalance`.
//!
//! A build with the `pq` feature accepts PQ addresses beside transparent addresses. A build
//! without it refuses them as invalid addresses.

use tower::buffer::Buffer;

use zakura_chain::{
    chain_tip::NoChainTip,
    parameters::{Network, NetworkKind},
    transparent,
};
use zakura_node_services::BoxError;
use zakura_test::mock_service::MockService;

use crate::{
    methods::{GetAddressBalanceRequest, GetAddressUtxosRequest, RpcServer},
    server::error::LegacyCode,
};

use super::vectors::mock_rpc;

#[cfg(feature = "pq")]
use std::collections::{BTreeMap, HashSet};

#[cfg(feature = "pq")]
use zakura_chain::{
    amount::Amount,
    block::{self, Height},
    chain_tip::mock::MockChainTip,
    transaction,
    transparent::OutputIndex,
};
#[cfg(feature = "pq")]
use zakura_state::{
    AddressUtxos, OutputLocation, PqKeyUtxos, ReadRequest, ReadResponse, TransactionLocation,
    TransparentIndexesUnavailable,
};

#[cfg(feature = "pq")]
use zcash_address::unified::{
    Address, Encoding, MetadataItem, PqScheme, Receiver, Revision, Uitem,
};
#[cfg(feature = "pq")]
use zcash_protocol::consensus::NetworkType;

#[cfg(feature = "pq")]
use crate::methods::{
    GetAddressBalanceResponse, GetAddressTxIdsRequest, GetAddressUtxosResponse,
    GetAddressUtxosResponseObject, Utxo, UtxoAddress,
};

fn key(seed: u8) -> transparent::PqLock {
    transparent::PqLock {
        parameters: transparent::PqParameters::Bonsai,
        commitment: [seed; transparent::PQ_COMMITMENT_BYTES],
    }
}

/// Returns the Mainnet PQ address of [`key`]`(seed)`.
fn pq_address(seed: u8) -> transparent::PqAddress {
    transparent::PqAddress::new(NetworkKind::Mainnet, key(seed))
}

/// Encodes `items` as a Mainnet Revision 2 Unified Address.
#[cfg(feature = "pq")]
fn mainnet_r2(items: Vec<Uitem<Receiver>>) -> String {
    Address::try_from_items(Revision::R2, items)
        .expect("the items form a valid Revision 2 address")
        .encode(&NetworkType::Main)
}

/// Returns a spelling of [`pq_address`]`(seed)` with an Address Expiry item. It names the
/// same key, so a server answers it under the canonical string.
#[cfg(feature = "pq")]
fn pq_address_with_expiry(seed: u8) -> String {
    mainnet_r2(vec![
        Uitem::Data(pq_receiver(seed)),
        Uitem::Metadata(MetadataItem::ExpiryHeight(1_000_000)),
    ])
}

#[cfg(feature = "pq")]
fn pq_receiver(seed: u8) -> Receiver {
    Receiver::PqTransparent {
        scheme: PqScheme::Bonsai,
        commitment: key(seed).commitment,
    }
}

#[cfg(feature = "pq")]
fn t_address() -> transparent::Address {
    transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, [7; 20])
}

#[cfg(feature = "pq")]
fn txid(seed: u8) -> transaction::Hash {
    transaction::Hash([seed; 32])
}

#[cfg(feature = "pq")]
fn tip() -> Option<(Height, block::Hash)> {
    Some((Height(10), block::Hash([0x10; 32])))
}

#[cfg(feature = "pq")]
fn pq_coin(seed: u8, zatoshis: u64) -> transparent::PqOutput {
    transparent::PqOutput {
        value: Amount::try_from(zatoshis).unwrap(),
        lock: key(seed),
    }
}

/// Answers the read state's next request, which must be `request`, with `response`.
#[cfg(feature = "pq")]
async fn answer(
    read_state: &mut MockService<
        ReadRequest,
        ReadResponse,
        zakura_test::mock_service::PanicAssertion,
        BoxError,
    >,
    request: ReadRequest,
    response: ReadResponse,
) {
    read_state.expect_request(request).await.respond(response);
}

/// A mixed request returns the transparent outputs and the PQ coins in chain order. A PQ coin
/// has its normalized PQ address, an empty script, and output index `n + j`.
#[cfg(feature = "pq")]
#[tokio::test(flavor = "multi_thread")]
async fn getaddressutxos_merges_pq_coins_in_chain_order() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Network::Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let t_output = transparent::Output::new(Amount::try_from(5_000).unwrap(), t_address().script());
    let address_utxos = AddressUtxos::new(
        &Network::Mainnet,
        BTreeMap::from([(
            OutputLocation::from_usize(Height(7), 1, 0),
            t_output.clone(),
        )]),
        BTreeMap::from([(TransactionLocation::from_usize(Height(7), 1), txid(2))]),
        tip(),
    );
    // The second PQ coin is PQ output 0 of a transaction with two legacy outputs.
    let pq_utxos = PqKeyUtxos::new(
        BTreeMap::from([
            (
                OutputLocation::from_usize(Height(5), 1, 0),
                pq_coin(0xa, 7_000),
            ),
            (
                OutputLocation::from_usize(Height(9), 3, 2),
                pq_coin(0xb, 11_000),
            ),
        ]),
        BTreeMap::from([
            (TransactionLocation::from_usize(Height(5), 1), txid(1)),
            (TransactionLocation::from_usize(Height(9), 3), txid(3)),
        ]),
    );

    // The addresses spell key A three ways: bare, in upper case, and with an expiry item.
    // The reply names each of its coins once, by the canonical string.
    let with_expiry = pq_address_with_expiry(0xa);
    assert_ne!(with_expiry, pq_address(0xa).to_string());
    let request = GetAddressUtxosRequest::new(
        vec![
            pq_address(0xb).to_string(),
            t_address().to_string(),
            pq_address(0xa).to_string(),
            pq_address(0xa).to_string().to_uppercase(),
            with_expiry,
        ],
        true,
    );
    let response = tokio::spawn(async move { rpc.get_address_utxos(request).await });
    answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(tip())).await;
    answer(
        &mut read_state,
        ReadRequest::UtxosByAddresses(HashSet::from([t_address()])),
        ReadResponse::AddressUtxos(address_utxos),
    )
    .await;
    answer(
        &mut read_state,
        ReadRequest::UtxosByPqKeys(HashSet::from([key(0xa), key(0xb)])),
        ReadResponse::PqKeyUtxos(pq_utxos),
    )
    .await;
    answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(tip())).await;

    let response = response.await.unwrap().expect("the addresses are valid");
    let empty_script = transparent::Script::new(&[]);
    assert_eq!(
        response,
        GetAddressUtxosResponse::UtxosAndChainInfo(GetAddressUtxosResponseObject::new(
            vec![
                Utxo::new(
                    UtxoAddress::Pq(pq_address(0xa)),
                    txid(1),
                    OutputIndex::from_index(0),
                    empty_script.clone(),
                    7_000,
                    Height(5),
                ),
                Utxo::new(
                    t_address(),
                    txid(2),
                    OutputIndex::from_index(0),
                    t_output.lock_script,
                    5_000,
                    Height(7),
                ),
                Utxo::new(
                    UtxoAddress::Pq(pq_address(0xb)),
                    txid(3),
                    OutputIndex::from_index(2),
                    empty_script,
                    11_000,
                    Height(9),
                ),
            ],
            tip().unwrap().1,
            Height(10),
        )),
    );
    insta::assert_json_snapshot!("get_address_utxos_with_pq_coins", response);
}

/// A mixed request returns each transaction once, in chain order, within the height range.
#[cfg(feature = "pq")]
#[tokio::test(flavor = "multi_thread")]
async fn getaddresstxids_merges_and_deduplicates_pq_transactions() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (chain_tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(Height(10));
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Network::Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        chain_tip,
        rx,
    );

    let request = GetAddressTxIdsRequest::new(
        vec![t_address().to_string(), pq_address(0xa).to_string()],
        Some(2),
        Some(4),
    );
    let response = tokio::spawn(async move { rpc.get_address_tx_ids(request).await });
    answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(tip())).await;
    // Transaction 2 spends a transparent coin into a PQ coin, so both answers hold it.
    answer(
        &mut read_state,
        ReadRequest::TransactionIdsByAddresses {
            addresses: HashSet::from([t_address()]),
            height_range: Height(2)..=Height(4),
        },
        ReadResponse::AddressesTransactionIds(BTreeMap::from([
            (TransactionLocation::from_usize(Height(2), 1), txid(1)),
            (TransactionLocation::from_usize(Height(3), 1), txid(2)),
        ])),
    )
    .await;
    answer(
        &mut read_state,
        ReadRequest::TransactionIdsByPqKeys {
            keys: HashSet::from([key(0xa)]),
            height_range: Height(2)..=Height(4),
        },
        ReadResponse::PqKeysTransactionIds(BTreeMap::from([
            (TransactionLocation::from_usize(Height(2), 0), txid(0)),
            (TransactionLocation::from_usize(Height(3), 1), txid(2)),
            (TransactionLocation::from_usize(Height(4), 2), txid(3)),
        ])),
    )
    .await;
    answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(tip())).await;

    let response = response.await.unwrap().expect("the addresses are valid");
    assert_eq!(
        response,
        [txid(0), txid(1), txid(2), txid(3)].map(|txid| txid.to_string()),
    );
}

/// A mixed request sums the balances and the received totals of both kinds.
#[cfg(feature = "pq")]
#[tokio::test(flavor = "multi_thread")]
async fn getaddressbalance_sums_transparent_and_pq_balances() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Network::Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let request =
        GetAddressBalanceRequest::new(vec![t_address().to_string(), pq_address(0xa).to_string()]);
    let response = tokio::spawn(async move { rpc.get_address_balance(request).await });
    answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(tip())).await;
    answer(
        &mut read_state,
        ReadRequest::AddressBalance(HashSet::from([t_address()])),
        ReadResponse::AddressBalance {
            balance: Amount::try_from(1_000).unwrap(),
            received: 5_000,
        },
    )
    .await;
    answer(
        &mut read_state,
        ReadRequest::PqKeyBalance(HashSet::from([key(0xa)])),
        ReadResponse::PqKeyBalance {
            balance: Amount::try_from(2_000).unwrap(),
            received: 3_000,
        },
    )
    .await;
    answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(tip())).await;

    let response = response.await.unwrap().expect("the addresses are valid");
    assert_eq!(response, GetAddressBalanceResponse::new(3_000, 8_000));
}

/// A block committed between the transparent and the PQ read makes the method read both
/// again, so the answer comes from one best chain.
#[cfg(feature = "pq")]
#[tokio::test(flavor = "multi_thread")]
async fn address_methods_reread_when_the_best_chain_changes() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Network::Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );
    let next_tip = Some((Height(11), block::Hash([0x11; 32])));
    let balance = |zatoshis: u64| ReadResponse::AddressBalance {
        balance: Amount::try_from(zatoshis).unwrap(),
        received: zatoshis,
    };
    let pq_balance = |zatoshis: u64| ReadResponse::PqKeyBalance {
        balance: Amount::try_from(zatoshis).unwrap(),
        received: zatoshis,
    };
    let t_request = ReadRequest::AddressBalance(HashSet::from([t_address()]));
    let pq_request = ReadRequest::PqKeyBalance(HashSet::from([key(0xa)]));

    let request =
        GetAddressBalanceRequest::new(vec![t_address().to_string(), pq_address(0xa).to_string()]);
    let response = {
        let rpc = rpc.clone();
        tokio::spawn(async move { rpc.get_address_balance(request).await })
    };

    // A block moves 1,000 from the transparent address to the PQ key during the first
    // attempt, so the first attempt counts it twice.
    answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(tip())).await;
    answer(&mut read_state, t_request.clone(), balance(1_000)).await;
    answer(&mut read_state, pq_request.clone(), pq_balance(3_000)).await;
    answer(
        &mut read_state,
        ReadRequest::Tip,
        ReadResponse::Tip(next_tip),
    )
    .await;

    answer(
        &mut read_state,
        ReadRequest::Tip,
        ReadResponse::Tip(next_tip),
    )
    .await;
    answer(&mut read_state, t_request.clone(), balance(0)).await;
    answer(&mut read_state, pq_request.clone(), pq_balance(3_000)).await;
    answer(
        &mut read_state,
        ReadRequest::Tip,
        ReadResponse::Tip(next_tip),
    )
    .await;

    let response = response
        .await
        .unwrap()
        .expect("the second attempt reads one chain");
    assert_eq!(response, GetAddressBalanceResponse::new(3_000, 3_000));

    // A chain that changes during every attempt fails the call.
    let request =
        GetAddressBalanceRequest::new(vec![t_address().to_string(), pq_address(0xa).to_string()]);
    let response = tokio::spawn(async move { rpc.get_address_balance(request).await });
    for height in 0..4 {
        let before = Some((Height(20 + height), block::Hash([0x20; 32])));
        let after = Some((Height(21 + height), block::Hash([0x21; 32])));
        answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(before)).await;
        answer(&mut read_state, t_request.clone(), balance(0)).await;
        answer(&mut read_state, pq_request.clone(), pq_balance(0)).await;
        answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(after)).await;
    }
    let error = response
        .await
        .unwrap()
        .expect_err("the best chain changed during every attempt");
    assert_eq!(error.code(), i32::from(LegacyCode::Misc));
    read_state.expect_no_requests().await;
}

/// A Unified Address that is not a PQ address for the node's network makes every method fail
/// with `InvalidAddressOrKey`, before it asks the state.
#[cfg(feature = "pq")]
#[tokio::test(flavor = "multi_thread")]
async fn address_methods_refuse_invalid_pq_addresses() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (chain_tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(Height(10));
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Network::Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        chain_tip,
        rx,
    );

    let mainnet = pq_address(0xa).to_string();
    let mut changed = mainnet.clone();
    changed.replace_range(
        mainnet.len() - 1..,
        if mainnet.ends_with('q') { "p" } else { "q" },
    );
    let bad_addresses = [
        transparent::PqAddress::new(NetworkKind::Testnet, key(0xa)).to_string(),
        transparent::PqAddress::new(NetworkKind::Regtest, key(0xa)).to_string(),
        changed,
        mainnet[..mainnet.len() - 10].to_string(),
        // A valid mixed payment UA (Orchard + Bonsai): one lookup string must name one key.
        mainnet_r2(vec![
            Uitem::Data(Receiver::Orchard([7; 43])),
            Uitem::Data(pq_receiver(0xa)),
        ]),
    ];

    for bad_address in bad_addresses {
        let addresses = vec![t_address().to_string(), bad_address.clone()];

        let errors = [
            rpc.get_address_balance(GetAddressBalanceRequest::new(addresses.clone()))
                .await
                .expect_err("the PQ address is invalid"),
            rpc.get_address_utxos(GetAddressUtxosRequest::new(addresses.clone(), false))
                .await
                .expect_err("the PQ address is invalid"),
            rpc.get_address_tx_ids(GetAddressTxIdsRequest::new(addresses, None, None))
                .await
                .expect_err("the PQ address is invalid"),
        ];
        for error in errors {
            assert_eq!(
                error.code(),
                i32::from(LegacyCode::InvalidAddressOrKey),
                "{bad_address}",
            );
            assert!(
                error.message().contains("PQ address"),
                "{bad_address}: {error:?}"
            );
        }
    }

    read_state.expect_no_requests().await;
}

/// The methods return an error, never an empty list or a zero balance, when the state can't
/// answer from a complete index.
#[cfg(feature = "pq")]
#[tokio::test(flavor = "multi_thread")]
async fn address_methods_fail_closed_for_pq_addresses() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (chain_tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(Height(10));
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Network::Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        chain_tip,
        rx,
    );
    let keys = HashSet::from([key(0xa)]);
    let addresses = vec![pq_address(0xa).to_string()];
    let assert_unavailable = |error: crate::server::jsonrpc::ErrorObject| {
        assert_eq!(error.code(), i32::from(LegacyCode::Misc));
        assert!(error.message().contains("indexes are unavailable"));
    };

    // A PQ-only balance or transaction ID request reads only the PQ index.
    let balance = {
        let rpc = rpc.clone();
        let request = GetAddressBalanceRequest::new(addresses.clone());
        tokio::spawn(async move { rpc.get_address_balance(request).await })
    };
    read_state
        .expect_request(ReadRequest::PqKeyBalance(keys.clone()))
        .await
        .respond_error(Box::new(TransparentIndexesUnavailable));
    assert_unavailable(
        balance
            .await
            .unwrap()
            .expect_err("the index is unavailable"),
    );

    let tx_ids = {
        let rpc = rpc.clone();
        let request = GetAddressTxIdsRequest::new(addresses.clone(), None, None);
        tokio::spawn(async move { rpc.get_address_tx_ids(request).await })
    };
    read_state
        .expect_request(ReadRequest::TransactionIdsByPqKeys {
            keys: keys.clone(),
            height_range: Height(0)..=Height(10),
        })
        .await
        .respond_error(Box::new(TransparentIndexesUnavailable));
    assert_unavailable(tx_ids.await.unwrap().expect_err("the index is unavailable"));

    // A UTXO request also reads the transparent index, for the chain tip. Either error fails
    // the call.
    let utxos = tokio::spawn(async move {
        rpc.get_address_utxos(GetAddressUtxosRequest::new(addresses, false))
            .await
    });
    answer(&mut read_state, ReadRequest::Tip, ReadResponse::Tip(tip())).await;
    answer(
        &mut read_state,
        ReadRequest::UtxosByAddresses(HashSet::new()),
        ReadResponse::AddressUtxos(AddressUtxos::new(
            &Network::Mainnet,
            BTreeMap::new(),
            BTreeMap::new(),
            tip(),
        )),
    )
    .await;
    read_state
        .expect_request(ReadRequest::UtxosByPqKeys(keys))
        .await
        .respond_error(Box::new(TransparentIndexesUnavailable));
    assert_unavailable(utxos.await.unwrap().expect_err("the index is unavailable"));

    read_state.expect_no_requests().await;
}

/// A build without the `pq` feature refuses a valid PQ address as an invalid address, before
/// it asks the state.
#[cfg(not(feature = "pq"))]
#[tokio::test(flavor = "multi_thread")]
async fn address_methods_refuse_pq_addresses_without_the_pq_feature() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Network::Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let addresses = vec![pq_address(0xa).to_string()];
    let errors = [
        rpc.get_address_balance(GetAddressBalanceRequest::new(addresses.clone()))
            .await
            .expect_err("a build without the pq feature accepts no PQ address"),
        rpc.get_address_utxos(GetAddressUtxosRequest::new(addresses, false))
            .await
            .expect_err("a build without the pq feature accepts no PQ address"),
    ];
    for error in errors {
        assert_eq!(error.code(), i32::from(LegacyCode::InvalidAddressOrKey));
    }

    read_state.expect_no_requests().await;
}

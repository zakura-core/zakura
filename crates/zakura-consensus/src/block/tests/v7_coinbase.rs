//! The block rules on a v7 coinbase transaction's coinbase bundle and value pool deltas
//! ([ZIP 248]).
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use std::collections::HashMap;
use zakura_chain::{
    amount::NonNegative,
    parameters::{
        subsidy::{funding_stream_values, FundingStreamReceiver},
        testnet::{ConfiguredFundingStreamRecipient, ConfiguredFundingStreams, RegtestParameters},
    },
    transaction::{
        v7::{CoinbaseBundle, LockboxDeposit, LockboxId, V7Fields, ValueDeltas},
        HashType,
    },
};

use zcash_script::script::Code;
use zcash_transparent::pq;

use super::*;

/// The height of the tested block, which is after NU7 and NU8.
const HEIGHT: Height = Height(7);

/// The fees of the block's other transactions, whichever their versions: v7
/// transactions state theirs, and earlier ones leave theirs implicitly.
const FEES: i64 = 10_000;

/// The ZIP 235 contribution of `fees`: 60% from NU7, rounded down.
fn nsm_fee_contribution(fees: i64) -> i64 {
    fees * 6 / 10
}

/// A Regtest network with NU7 at height 5, NU8 at height 6, and a lockbox funding
/// stream.
fn network() -> Network {
    network_paying(&[(FundingStreamReceiver::Deferred, 12)])
}

/// A Regtest network like [`network`], whose funding streams pay each lockbox in
/// `lockboxes` its numerator.
fn network_paying(lockboxes: &[(FundingStreamReceiver, u64)]) -> Network {
    Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu6_3: Some(1),
            nu7: Some(5),
            nu8: Some(6),
            nu9: None,
            ..Default::default()
        },
        funding_streams: Some(vec![ConfiguredFundingStreams {
            height_range: Some(Height(1)..Height(100)),
            recipients: Some(
                lockboxes
                    .iter()
                    .map(|&(receiver, numerator)| ConfiguredFundingStreamRecipient {
                        receiver,
                        numerator,
                        addresses: None,
                    })
                    .collect(),
            ),
        }]),
        ..Default::default()
    })
}

struct Expected {
    subsidy: Amount<NonNegative>,
    lockbox: Amount<NonNegative>,
    fdldf: Amount<NonNegative>,
}

fn expected(network: &Network) -> Expected {
    let subsidy = block_subsidy(HEIGHT, network, Some(MAX_MONEY.try_into().expect("valid")))
        .expect("the block has a subsidy");
    let mut streams =
        funding_stream_values(HEIGHT, network, subsidy).expect("the stream values are valid");
    let lockbox = streams
        .remove(&FundingStreamReceiver::Deferred)
        .expect("the network has a lockbox stream");
    let fdldf = streams
        .remove(&FundingStreamReceiver::Fdldf)
        .unwrap_or_default();
    Expected {
        subsidy,
        lockbox,
        fdldf,
    }
}

struct CoinbaseFields {
    height: Height,
    subsidy: Amount<NonNegative>,
    deposits: Vec<LockboxDeposit>,
    coinbase_delta: i64,
    fee_delta: i64,
    nsm_delta: i64,
}

/// A v7 coinbase transaction for a block at [`HEIGHT`] with `fees`, whose fields and deltas
/// are set by `edit`, starting from the valid ones.
fn coinbase(network: &Network, fees: i64, edit: impl FnOnce(&mut CoinbaseFields)) -> Transaction {
    let Expected {
        subsidy,
        lockbox,
        fdldf,
    } = expected(network);
    let mut deposits = vec![LockboxDeposit {
        lockbox_id: LockboxId::DEFERRED_POOL,
        value: lockbox,
    }];
    if !fdldf.is_zero() {
        deposits.push(LockboxDeposit {
            lockbox_id: LockboxId::FDLDF_POOL,
            value: fdldf,
        });
    }
    let mut fields = CoinbaseFields {
        height: HEIGHT,
        subsidy,
        deposits,
        coinbase_delta: i64::from(subsidy)
            - i64::from(lockbox)
            - i64::from(fdldf)
            - nsm_fee_contribution(fees),
        fee_delta: fees,
        nsm_delta: 0,
    };
    edit(&mut fields);
    v7_coinbase(&fields)
}

/// A v7 coinbase transaction with `fields`, whose transparent output pays what its deltas
/// release, so the transaction balances.
fn v7_coinbase(fields: &CoinbaseFields) -> Transaction {
    let paid = fields.coinbase_delta + fields.fee_delta + fields.nsm_delta;
    let amount = |zatoshis: i64| -> Amount<NegativeAllowed> { zatoshis.try_into().expect("valid") };
    Transaction::V7Standard {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: fields.height,
        inputs: Vec::new(),
        outputs: vec![transparent::Output {
            value: paid.try_into().expect("valid"),
            lock_script: transparent::Script::new(&[0x51]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: amount(-paid),
                coinbase: amount(fields.coinbase_delta),
                fee: amount(fields.fee_delta),
                nsm: amount(fields.nsm_delta),
            },
            coinbase: Some(
                CoinbaseBundle::new(
                    fields.height,
                    fields.subsidy,
                    fields.deposits.clone(),
                    b"miner".to_vec(),
                    None,
                )
                .expect("the coinbase fields are in range"),
            ),
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    }
}

fn miner_fees_are_valid(
    network: &Network,
    fees: i64,
    coinbase: &Transaction,
) -> Result<(), BlockError> {
    let Expected {
        subsidy,
        lockbox,
        fdldf,
    } = expected(network);
    check::miner_fees_are_valid(
        coinbase,
        HEIGHT,
        fees.try_into().expect("valid"),
        subsidy,
        check::LockboxFlows {
            deposit: lockbox,
            fdldf_deposit: fdldf,
            disbursement: Amount::zero(),
        },
        network,
    )
}

fn subsidy_error(error: SubsidyError) -> Result<(), BlockError> {
    Err(BlockError::Transaction(TransactionError::Subsidy(error)))
}

#[test]
fn v7_coinbase_matching_its_block_is_valid() {
    let _init_guard = zakura_test::init();
    let network = network();
    assert!(!expected(&network).lockbox.is_zero());
    assert_eq!(
        miner_fees_are_valid(&network, FEES, &coinbase(&network, FEES, |_| {})),
        Ok(())
    );
}

/// With an FDLDF stream, a v7 coinbase deposits its share into `FDLDF_POOL` beside the
/// deferred deposit, as ZIP 1018 and ZIP 248 require. A coinbase that pays the share to
/// the miner instead is invalid.
#[test]
fn v7_coinbase_deposits_into_each_lockbox() {
    let _init_guard = zakura_test::init();
    let network = network_paying(&[
        (FundingStreamReceiver::Deferred, 12),
        (FundingStreamReceiver::Fdldf, 8),
    ]);
    let fdldf = expected(&network).fdldf;
    assert!(!fdldf.is_zero());

    assert_eq!(
        miner_fees_are_valid(&network, FEES, &coinbase(&network, FEES, |_| {})),
        Ok(())
    );
    let fdldf_to_miner = coinbase(&network, FEES, |f| {
        f.deposits.pop();
        f.coinbase_delta += i64::from(fdldf);
    });
    assert_eq!(
        miner_fees_are_valid(&network, FEES, &fdldf_to_miner),
        subsidy_error(SubsidyError::V7CoinbaseLockboxMismatch)
    );

    // The total output counts the FDLDF deposit and a ZIP 233 removal together.
    let fdldf_and_removal = coinbase(&network, FEES, |f| f.nsm_delta = -1_000);
    assert_eq!(
        miner_fees_are_valid(&network, FEES, &fdldf_and_removal),
        Ok(())
    );
}

/// When the ZIP 235 fee contribution exceeds the subsidy less the lockbox deposit, the
/// coinbase delta is negative, and the block is still valid.
#[test]
fn v7_coinbase_delta_can_be_negative() {
    let _init_guard = zakura_test::init();
    let network = network();
    let fees = 10_000_000_000; // 100 ZEC
    let Expected {
        subsidy, lockbox, ..
    } = expected(&network);
    assert!(nsm_fee_contribution(fees) > i64::from(subsidy) - i64::from(lockbox));

    let coinbase = coinbase(&network, fees, |_| {});
    let deltas = coinbase
        .v7_fields()
        .expect("the fixture is a v7 transaction")
        .value_deltas;
    assert!(i64::from(deltas.coinbase) < 0);
    assert_eq!(miner_fees_are_valid(&network, fees, &coinbase), Ok(()));
}

/// ZIP 233 counts the value a coinbase transaction removes from circulation as part of
/// its total output, so a coinbase that pays out less by that amount still claims the
/// whole subsidy and fees.
#[test]
fn v7_coinbase_may_remove_value_from_circulation() {
    let _init_guard = zakura_test::init();
    let network = network();
    let coinbase = coinbase(&network, FEES, |f| f.nsm_delta = -1_000);
    assert_eq!(miner_fees_are_valid(&network, FEES, &coinbase), Ok(()));
}

#[test]
fn v7_coinbase_fields_must_match_the_block() {
    let _init_guard = zakura_test::init();
    let network = network();

    let cases: [(fn(&mut CoinbaseFields), SubsidyError); 8] = [
        (
            |f| f.height = Height(8),
            SubsidyError::V7CoinbaseHeightMismatch,
        ),
        (
            |f| f.subsidy = (f.subsidy + Amount::<NonNegative>::try_from(1).unwrap()).unwrap(),
            SubsidyError::V7CoinbaseSubsidyMismatch,
        ),
        (
            |f| {
                f.deposits[0].value =
                    (f.deposits[0].value - Amount::<NonNegative>::try_from(1).unwrap()).unwrap()
            },
            SubsidyError::V7CoinbaseLockboxMismatch,
        ),
        // A deposit that the funding streams make, left out.
        (
            |f| f.deposits.clear(),
            SubsidyError::V7CoinbaseLockboxMismatch,
        ),
        // A deposit into FDLDF_POOL (lockbox 1). The registry assigns it, so the
        // transaction rule check accepts it, but no funding stream here deposits into it.
        (
            |f| {
                f.deposits.push(LockboxDeposit {
                    lockbox_id: LockboxId::new(1),
                    value: Amount::try_from(1).unwrap(),
                })
            },
            SubsidyError::V7CoinbaseLockboxMismatch,
        ),
        // A deposit into a lockbox that the registry does not assign.
        (
            |f| {
                f.deposits.push(LockboxDeposit {
                    lockbox_id: LockboxId::new(2),
                    value: Amount::try_from(1).unwrap(),
                })
            },
            SubsidyError::V7CoinbaseLockboxMismatch,
        ),
        // A miner that keeps the ZIP 235 fee contribution through its coinbase delta.
        (
            |f| f.coinbase_delta += nsm_fee_contribution(FEES),
            SubsidyError::V7CoinbaseDeltaMismatch,
        ),
        // A miner that claims more fees than the block's transactions pay.
        (|f| f.fee_delta += 1, SubsidyError::V7CoinbaseFeesMismatch),
    ];
    for (edit, error) in cases {
        assert_eq!(
            miner_fees_are_valid(&network, FEES, &coinbase(&network, FEES, edit)),
            subsidy_error(error)
        );
    }
}

/// A coinbase that moves value between its coinbase and fee deltas still pays the
/// same total, but each delta must state its own amount. The fee delta is checked
/// first.
#[test]
fn v7_coinbase_deltas_are_checked_separately() {
    let _init_guard = zakura_test::init();
    let network = network();
    let shifted = coinbase(&network, FEES, |f| {
        f.coinbase_delta += 1;
        f.fee_delta -= 1;
    });
    assert_eq!(
        miner_fees_are_valid(&network, FEES, &shifted),
        subsidy_error(SubsidyError::V7CoinbaseFeesMismatch)
    );
    let shifted = coinbase(&network, FEES, |f| f.coinbase_delta += 1);
    assert_eq!(
        miner_fees_are_valid(&network, FEES, &shifted),
        subsidy_error(SubsidyError::V7CoinbaseDeltaMismatch)
    );
}

/// ZIP 248 has no bundle that pays out of the lockbox, so at a ZIP 271 disbursement
/// height only a coinbase transaction before v7 can pay the disbursement.
#[test]
fn lockbox_disbursements_need_a_coinbase_before_v7() {
    let _init_guard = zakura_test::init();
    let network = network();
    let Expected {
        subsidy, lockbox, ..
    } = expected(&network);
    let disbursement = Amount::<NonNegative>::try_from(1_000).expect("valid");
    let flows = check::LockboxFlows {
        deposit: lockbox,
        disbursement,
        ..Default::default()
    };
    let fees = Amount::<NonNegative>::try_from(FEES).expect("valid");
    let miner_share = FEES - nsm_fee_contribution(FEES);
    let check = |coinbase: &Transaction| {
        check::miner_fees_are_valid(coinbase, HEIGHT, fees, subsidy, flows, &network)
    };

    // A v6 coinbase pays the miner and the disbursement, and the lockbox funds the
    // disbursement.
    let output = |value: i64| transparent::Output {
        value: value.try_into().expect("valid"),
        lock_script: transparent::Script::new(&[0x51]),
    };
    let v6 = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: HEIGHT,
        inputs: vec![transparent::Input::Coinbase {
            height: HEIGHT,
            data: Vec::new(),
            sequence: u32::MAX,
        }],
        outputs: vec![
            output(i64::from(subsidy) - i64::from(lockbox) + miner_share),
            output(i64::from(disbursement)),
        ],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
    };
    assert_eq!(check(&v6), Ok(()));

    // A v7 coinbase's deltas balance only without the disbursement output, and then the
    // total output falls short of the disbursement.
    assert_eq!(
        check(&coinbase(&network, FEES, |_| {})),
        subsidy_error(SubsidyError::InvalidMinerFees)
    );
}

/// A v7 coinbase transaction that spends a transparent output fails with the coinbase
/// rule, before the block looks the output up.
#[test]
fn v7_coinbase_with_a_transparent_input_fails_the_coinbase_check() {
    let _init_guard = zakura_test::init();
    let network = network();
    let mut coinbase = coinbase(&network, FEES, |_| {});
    let Transaction::V7Standard { inputs, .. } = &mut coinbase else {
        unreachable!("the fixture is a v7 transaction");
    };
    inputs.push(transparent::Input::PrevOut {
        outpoint: transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([1; 32]),
            index: 0,
        },
        unlock_script: transparent::Script::new(&[]),
        sequence: u32::MAX,
    });
    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes");
    block.transactions = vec![Arc::new(coinbase)];

    assert_eq!(
        check::coinbase_is_first(&block).map(|_| ()),
        Err(BlockError::Transaction(
            TransactionError::CoinbaseHasTransparentInput
        ))
    );
}

/// The height of the mixed-version block, at which NU7 and NU8 activate.
const MIXED_HEIGHT: Height = Height(2);

/// A Regtest network that activates NU6.3 at height 1 and NU7 and NU8, and with NU8 the
/// post-quantum (PQ) transparent entries, at [`MIXED_HEIGHT`], without funding streams, and
/// with ZIP 234 reissuance far away.
fn mixed_network() -> Network {
    Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu6_3: Some(1),
            nu7: Some(MIXED_HEIGHT.0),
            nu8: Some(MIXED_HEIGHT.0),
            nu9: None,
            ..Default::default()
        },
        test_nsm_reissuance_height: Some(Height(1_000)),
        ..Default::default()
    })
}

/// A P2SH output whose redeem script is `OP_TRUE`, so that spends need no signature.
fn anyone_can_spend(value: i64) -> transparent::Output {
    let mut lock_script = vec![0xa9, 0x14];
    lock_script.extend_from_slice(&[
        0xda, 0x17, 0x45, 0xe9, 0xb5, 0x49, 0xbd, 0x0b, 0xfa, 0x1a, 0x56, 0x99, 0x71, 0xc7, 0x7e,
        0xba, 0x30, 0xcd, 0x5a, 0x4b,
    ]);
    lock_script.push(0x87);
    transparent::Output {
        value: value.try_into().expect("valid"),
        lock_script: transparent::Script::new(&lock_script),
    }
}

fn spend(index: u32) -> transparent::Input {
    transparent::Input::PrevOut {
        outpoint: parent_outpoint(index),
        // Pushes the redeem script `OP_TRUE`.
        unlock_script: transparent::Script::new(&[0x01, 0x51]),
        sequence: u32::MAX,
    }
}

fn parent_outpoint(index: u32) -> transparent::OutPoint {
    transparent::OutPoint {
        hash: zakura_chain::transaction::Hash([7; 32]),
        index,
    }
}

/// Each transaction spends one parent output of 10_000 zatoshis: the v5 transaction
/// leaves a fee of 1_000 and the v6 transaction 2_000, implicitly, and the v7 transaction
/// states 3_000.
fn mixed_block(network: &Network, coinbase_fee_delta: i64) -> Block {
    let fees = 6_000;
    let subsidy = block_subsidy(MIXED_HEIGHT, network, None).expect("the block has a subsidy");
    let coinbase = v7_coinbase(&CoinbaseFields {
        height: MIXED_HEIGHT,
        subsidy,
        deposits: Vec::new(),
        coinbase_delta: i64::from(subsidy) - nsm_fee_contribution(fees),
        fee_delta: coinbase_fee_delta,
        nsm_delta: 0,
    });
    let v5 = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![spend(0)],
        outputs: vec![anyone_can_spend(9_000)],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let v6 = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![spend(1)],
        outputs: vec![anyone_can_spend(8_000)],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
    };
    let v7 = Transaction::V7Standard {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![spend(2)],
        outputs: vec![anyone_can_spend(7_000)],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 3_000.try_into().expect("valid"),
                fee: (-3_000).try_into().expect("valid"),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    };

    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes");
    block.transactions = [coinbase, v5, v6, v7].map(Arc::new).to_vec();
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
    block
}

/// Checks a block proposal with the real transaction verifier, against a state whose
/// parent has the outputs that [`mixed_block`] spends.
async fn check_proposal(network: &Network, block: Block) -> Result<block::Hash, VerifyBlockError> {
    let parent_coins = (0..3)
        .map(|index| {
            (
                parent_outpoint(index),
                transparent::Utxo::new(anyone_can_spend(10_000), Height(1), false),
            )
        })
        .collect();
    check_proposal_with(network, block, parent_coins).await.0
}

/// Checks a block proposal with the real transaction verifier, against a state whose
/// parent has `parent_coins`. The state returns only the coins the block verifier asks
/// for, and the outpoints it asked for are returned beside the result.
async fn check_proposal_with(
    network: &Network,
    block: Block,
    parent_coins: HashMap<transparent::OutPoint, transparent::Utxo>,
) -> (
    Result<block::Hash, VerifyBlockError>,
    Vec<transparent::OutPoint>,
) {
    let parent_coins = Arc::new(parent_coins);
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let state = {
        let requested = requested.clone();
        service_fn(move |request: zs::Request| {
            let parent_coins = parent_coins.clone();
            let requested = requested.clone();
            async move {
                Ok::<_, BoxError>(match request {
                    // Only the parent, the genesis block's null hash, is known.
                    zs::Request::KnownBlock(hash) => zs::Response::KnownBlock(
                        (hash == block::Hash([0; 32])).then_some(zs::KnownBlock::Finalized),
                    ),
                    zs::Request::CheckParentInputs { outpoints, .. } => {
                        requested.lock().unwrap().extend(outpoints.iter().copied());
                        let unspent: Result<HashMap<_, _>, _> = outpoints
                            .iter()
                            .map(|outpoint| {
                                parent_coins
                                    .get(outpoint)
                                    .map(|coin| {
                                        (
                                            *outpoint,
                                            zakura_chain::transparent::OrderedUtxo::from_utxo(
                                                coin.clone(),
                                                1,
                                            ),
                                        )
                                    })
                                    .ok_or(*outpoint)
                            })
                            .collect();
                        zs::Response::ParentInputs(match unspent {
                            Ok(unspent) => zs::ParentInputs::Unspent(Arc::new(
                                zs::ParentUtxos::new_for_test(block::Hash([0; 32]), unspent),
                            )),
                            Err(outpoint) => zs::ParentInputs::Missing(outpoint),
                        })
                    }
                    zs::Request::CheckBlockProposalValidity(_) => zs::Response::ValidBlockProposal,
                    _ => panic!("unexpected state request: {request:?}"),
                })
            }
        })
    };
    let transactions = crate::transaction::Verifier::new_for_tests(
        network,
        service_fn(|_| async { unreachable!("block transactions do not query the state") }),
    );
    let result = SemanticBlockVerifier::new(
        network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(Buffer::new(transactions, 4)),
    )
    .oneshot(Request::CheckProposal(Arc::new(block).into()))
    .await;
    let requested = requested.lock().unwrap().clone();
    (result, requested)
}

/// A v7 coinbase transaction collects the fees of v5 and v6 transactions, which leave
/// theirs implicitly, and of v7 transactions, which state theirs.
#[tokio::test]
async fn v7_coinbase_collects_the_fees_of_every_transaction_version() {
    let _init_guard = zakura_test::init();
    let network = mixed_network();

    let block = mixed_block(&network, 6_000);
    assert_eq!(
        check_proposal(&network, block.clone())
            .await
            .map_err(|error| error.to_string()),
        Ok(block.hash())
    );

    let result = check_proposal(&network, mixed_block(&network, 6_001)).await;
    assert!(
        matches!(
            result,
            Err(VerifyBlockError::Block {
                source: BlockError::Transaction(TransactionError::Subsidy(
                    SubsidyError::V7CoinbaseFeesMismatch
                )),
            })
        ),
        "{result:?}"
    );
}

/// Makes the v7 transaction of a [`mixed_block`] remove `removed` from circulation
/// (ZIP 233) and its coinbase remove `coinbase_removed`, each paying out that much less.
fn with_removals(mut block: Block, removed: i64, coinbase_removed: i64) -> Block {
    let last = block.transactions.len() - 1;
    for (index, removal) in [(0, coinbase_removed), (last, removed)] {
        let Transaction::V7Standard {
            outputs, v7_fields, ..
        } = Arc::make_mut(&mut block.transactions[index])
        else {
            unreachable!("the mixed block's coinbase and last transaction are v7");
        };
        let value = i64::from(outputs[0].value) - removal;
        outputs[0].value = value.try_into().expect("valid");
        let deltas = &mut v7_fields.value_deltas;
        deltas.transparent = (i64::from(deltas.transparent) + removal)
            .try_into()
            .expect("valid");
        deltas.nsm = (-removal).try_into().expect("valid");
    }
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
    block
}

/// A block whose v7 transactions remove value from circulation (ZIP 233) is valid. The
/// removed value leaves the chain value pools, so it comes off the issued supply and is
/// added to the ZIP 234 NSM value balance.
#[tokio::test]
async fn v7_removals_leave_the_issued_supply() {
    let _init_guard = zakura_test::init();
    let network = mixed_network();
    let parent_coins: HashMap<_, _> = (0..3)
        .map(|index| {
            (
                parent_outpoint(index),
                transparent::Utxo::new(anyone_can_spend(10_000), Height(1), false),
            )
        })
        .collect();
    let pool_change = |block: &Block| {
        block
            .chain_value_pool_change(&network, &parent_coins, None)
            .expect("the block's value balance is valid")
    };

    let plain = mixed_block(&network, 6_000);
    let removing = with_removals(plain.clone(), 500, 250);
    assert_eq!(
        check_proposal(&network, removing.clone())
            .await
            .map_err(|error| error.to_string()),
        Ok(removing.hash())
    );

    let (plain, removing) = (pool_change(&plain), pool_change(&removing));
    let total = |change: zakura_chain::value_balance::ValueBalance<NegativeAllowed>| {
        i64::from(change.total().expect("the total is valid"))
    };
    assert_eq!(total(removing), total(plain) - 750);
    assert_eq!(
        i64::from(removing.nsm_value_balance_amount()),
        i64::from(plain.nsm_value_balance_amount()) + 750
    );
}

/// A v7 transaction decodes a null prevout as a spend. The block's quick checks reject
/// it, and they run before the block looks up its parent's outputs, which cannot contain
/// the null previous output.
#[tokio::test]
async fn v7_null_prevout_fails_the_block_quick_checks() {
    let _init_guard = zakura_test::init();
    let network = mixed_network();
    let mut block = mixed_block(&network, 6_000);
    let v7 = Arc::make_mut(
        block
            .transactions
            .last_mut()
            .expect("the mixed block ends with its v7 transaction"),
    );
    let Transaction::V7Standard { inputs, .. } = v7 else {
        unreachable!("the mixed block ends with its v7 transaction");
    };
    let transparent::Input::PrevOut { outpoint, .. } = &mut inputs[0] else {
        unreachable!("the v7 transaction spends a parent output");
    };
    *outpoint = transparent::OutPoint::NULL;
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();

    assert_eq!(
        check::coinbase_is_first(&block).map(|_| ()),
        Err(BlockError::Transaction(
            TransactionError::NonCoinbaseHasNullPrevout
        ))
    );
    let result = check_proposal(&network, block).await;
    assert!(
        matches!(
            result,
            Err(VerifyBlockError::Block {
                source: BlockError::Transaction(TransactionError::NonCoinbaseHasNullPrevout),
            })
        ),
        "{result:?}"
    );
}

/// Both variants must pass ordinary coinbase output recovery, even for payloads
/// outside the standard relay set.
#[tokio::test]
async fn v7_coinbase_payloads_do_not_bypass_output_recovery() {
    let _init_guard = zakura_test::init();
    let mut bundle = v5_transactions(Network::new_default_testnet().block_iter())
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("the test vectors have an Orchard bundle");
    // A coinbase transaction must not enable spends, which is checked first.
    bundle.flags = zakura_chain::orchard::Flags::ENABLE_OUTPUTS;
    let entries = ironwood::OpaquePayloads::from_payloads(vec![[0xd1; 1600]; bundle.actions.len()])
        .expect("an Orchard bundle has an action");
    let with_fields = bundle
        .clone()
        .with_opaque_payloads(entries)
        .expect("there is one entry per action");
    let block_with = |network: &Network, ironwood: ironwood::ShieldedData| {
        let mut block = mixed_block(network, 6_000);
        // The mixed-block fixture defaults to NU8. All four transactions must
        // name the branch active at this height to reach output recovery.
        for tx in &mut block.transactions {
            match Arc::make_mut(tx) {
                Transaction::V5 {
                    network_upgrade, ..
                }
                | Transaction::V6 {
                    network_upgrade, ..
                }
                | Transaction::V7Standard {
                    network_upgrade, ..
                } => *network_upgrade = NetworkUpgrade::Nu9,
                _ => unreachable!("mixed block contains only v5 through v7"),
            }
        }
        let coinbase = Arc::make_mut(&mut block.transactions[0]);
        let Transaction::V7Standard {
            ironwood_shielded_data,
            ..
        } = coinbase
        else {
            unreachable!("the mixed block starts with its v7 coinbase transaction");
        };
        *ironwood_shielded_data = Some(Box::new(ironwood));
        Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
        block
    };

    let after_nu9 = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu6_3: Some(1),
            nu7: Some(MIXED_HEIGHT.0),
            nu8: Some(MIXED_HEIGHT.0),
            nu9: Some(MIXED_HEIGHT.0),
            ..Default::default()
        },
        test_nsm_reissuance_height: Some(Height(1_000)),
        ..Default::default()
    });
    for data in [bundle, with_fields] {
        let block = block_with(&after_nu9, data);
        check::coinbase_is_first(&block).expect("spends disabled");
        let result = check_proposal(&after_nu9, block).await;
        assert!(
            matches!(
                result,
                Err(VerifyBlockError::Transaction(
                    TransactionError::CoinbaseOutputsNotDecryptable
                ))
            ),
            "{result:?}"
        );
    }
}

fn one_zatoshi() -> Amount<NonNegative> {
    Amount::try_from(1).expect("valid")
}

/// A Bonsai post-quantum (PQ) output worth one zatoshi.
fn one_zatoshi_pq_output() -> transparent::PqOutput {
    transparent::PqOutput {
        value: one_zatoshi(),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [1; transparent::PQ_COMMITMENT_BYTES],
        },
    }
}

/// The miner fee rule counts a coinbase transaction's post-quantum (PQ) outputs once, as
/// transparent outputs: moving a zatoshi from the legacy output to a PQ output keeps the
/// coinbase balanced, and adding a PQ output on top of the full legacy payout overpays.
/// Both keep the deltas, so only the total output value differs.
#[test]
fn miner_fees_count_a_coinbase_pq_output_once() {
    let _init_guard = zakura_test::init();
    let network = network();
    let with_pq_output = |legacy_payout_cut: Amount<NonNegative>| {
        let mut coinbase = coinbase(&network, FEES, |_| {});
        let Transaction::V7Standard {
            outputs, v7_fields, ..
        } = &mut coinbase
        else {
            unreachable!("the fixture is a v7 transaction");
        };
        outputs[0].value =
            (outputs[0].value - legacy_payout_cut).expect("the coinbase pays the subsidy");
        v7_fields.pq_outputs.push(one_zatoshi_pq_output());
        coinbase
    };

    assert_eq!(
        miner_fees_are_valid(&network, FEES, &with_pq_output(one_zatoshi())),
        Ok(())
    );
    assert_eq!(
        miner_fees_are_valid(&network, FEES, &with_pq_output(Amount::zero())),
        subsidy_error(SubsidyError::InvalidMinerFees)
    );
}

/// A v7 coinbase transaction may pay post-quantum (PQ) outputs from the first NU8 block,
/// and they count towards its total output value like legacy outputs. The coinbase moves
/// one zatoshi from its legacy output to a PQ output, and keeps its deltas.
#[tokio::test]
async fn v7_coinbase_can_pay_a_pq_output_from_the_first_nu8_block() {
    let _init_guard = zakura_test::init();
    let pay_one_zatoshi_to_a_pq_output = |network: &Network| {
        let mut block = mixed_block(network, 6_000);
        let Transaction::V7Standard {
            outputs, v7_fields, ..
        } = Arc::make_mut(&mut block.transactions[0])
        else {
            unreachable!("the mixed block starts with its v7 coinbase transaction");
        };
        outputs[0].value =
            (outputs[0].value - one_zatoshi()).expect("the coinbase pays the subsidy");
        v7_fields.pq_outputs.push(one_zatoshi_pq_output());
        Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
        block
    };

    let network = mixed_network();
    let block = pay_one_zatoshi_to_a_pq_output(&network);
    assert_eq!(
        check_proposal(&network, block.clone())
            .await
            .map_err(|error| error.to_string()),
        Ok(block.hash())
    );
}

/// The parent's post-quantum (PQ) coin that [`pq_spend_block`] spends.
const PARENT_PQ_OUTPOINT: transparent::OutPoint = transparent::OutPoint {
    hash: zakura_chain::transaction::Hash([9; 32]),
    index: 0,
};

/// The Bonsai key that locks every PQ coin of [`pq_spend_block`], and its committed script.
fn pq_signer() -> (pq::bonsai::SigningKey, Code) {
    let key = pq::bonsai::SigningKey::from_seed(
        pq::bonsai::KeyMode::Regular,
        &[7; pq::bonsai::SEED_BYTES],
    );
    let script = pq::single_key::body(pq::ParameterSet::Bonsai, &key.public_key())
        .expect("a Bonsai key has a single-signer script");
    (key, script)
}

/// A PQ coin worth `value` locked to `script`.
fn pq_coin(value: u64, script: &Code) -> transparent::PqOutput {
    let commitment = *pq::output::PqOutput::committing_to(pq::ParameterSet::Bonsai, script)
        .expect("the single-signer script fits a commitment")
        .commitment();
    transparent::PqOutput {
        value: value.try_into().expect("valid"),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment,
        },
    }
}

/// Pushes `bytes` with the shortest opcode that can carry them, which PQ inputs must use.
fn push(bytes: &[u8]) -> Vec<u8> {
    let mut result = match bytes.len() {
        length @ 2..=0x4b => vec![u8::try_from(length).expect("checked by the match")],
        length @ 0x4c..=0xff => vec![0x4c, u8::try_from(length).expect("checked by the match")],
        length => {
            let mut prefix = vec![0x4d];
            prefix.extend_from_slice(
                &u16::try_from(length)
                    .expect("PQ signatures and scripts fit a two-byte push")
                    .to_le_bytes(),
            );
            prefix
        }
    };
    result.extend_from_slice(bytes);
    result
}

/// A v7 transaction that spends `inputs` and `pq_inputs` and pays `outputs` and
/// `pq_outputs`, leaving `fee`.
fn v7_transaction(
    inputs: Vec<transparent::Input>,
    pq_inputs: Vec<transparent::PqInput>,
    outputs: Vec<transparent::Output>,
    pq_outputs: Vec<transparent::PqOutput>,
    fee: i64,
) -> Transaction {
    Transaction::V7Standard {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: fee.try_into().expect("valid"),
                fee: (-fee).try_into().expect("valid"),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs,
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs,
        }),
    }
}

/// A block whose funding transaction moves the parent's legacy coin 0 to a PQ coin, and
/// whose spending transaction spends that PQ coin beside the parent's PQ coin at
/// [`PARENT_PQ_OUTPOINT`]. The parent's coins are each worth 10_000 zatoshis.
fn pq_spend_block(network: &Network) -> Block {
    let (key, script) = pq_signer();
    let fees = 3_000;
    let subsidy = block_subsidy(MIXED_HEIGHT, network, None).expect("the block has a subsidy");
    let coinbase = v7_coinbase(&CoinbaseFields {
        height: MIXED_HEIGHT,
        subsidy,
        deposits: Vec::new(),
        coinbase_delta: i64::from(subsidy) - nsm_fee_contribution(fees),
        fee_delta: fees,
        nsm_delta: 0,
    });
    let funding = v7_transaction(
        vec![spend(0)],
        Vec::new(),
        vec![anyone_can_spend(1_000)],
        vec![pq_coin(8_000, &script)],
        1_000,
    );
    // The PQ output follows the funding transaction's one legacy output.
    let funded = transparent::OutPoint {
        hash: funding.hash(),
        index: 1,
    };
    let pq_input = |outpoint| transparent::PqInput {
        outpoint,
        sequence: u32::MAX,
        unlock_script: transparent::Script::new(&[]),
    };
    let mut spending = v7_transaction(
        Vec::new(),
        vec![pq_input(PARENT_PQ_OUTPOINT), pq_input(funded)],
        vec![anyone_can_spend(16_000)],
        Vec::new(),
        2_000,
    );

    let spent = [pq_coin(10_000, &script), pq_coin(8_000, &script)];
    let context = pq::output::SIGNING_CONTEXT;
    let unlock_scripts: Vec<_> = (0..spent.len())
        .map(|index| {
            let digest = spending
                .v7_pq_input_sighash(&[], &spent, HashType::ALL, index)
                .expect("the spending transaction has this PQ input");
            let signature = key.sign(&digest.0, context).expect("signing succeeds");
            let mut unlock_script = push(&signature);
            unlock_script.extend(push(&script.0));
            transparent::Script::new(&unlock_script)
        })
        .collect();
    let Transaction::V7Standard { v7_fields, .. } = &mut spending else {
        unreachable!("the spending transaction is v7");
    };
    for (input, unlock_script) in v7_fields.pq_inputs.iter_mut().zip(unlock_scripts) {
        input.unlock_script = unlock_script;
    }

    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes");
    block.transactions = [coinbase, funding, spending].map(Arc::new).to_vec();
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
    block
}

/// A block asks its parent only for the coins that the block itself does not create, and
/// the transaction verifier finds a PQ coin created earlier in the block among the
/// block's own outputs.
#[tokio::test]
async fn a_block_asks_its_parent_only_for_coins_it_does_not_create() {
    let _init_guard = zakura_test::init();
    let network = mixed_network();
    let (_, script) = pq_signer();
    let parent_coins = HashMap::from([
        (
            parent_outpoint(0),
            transparent::Utxo::new(anyone_can_spend(10_000), Height(1), false),
        ),
        (
            PARENT_PQ_OUTPOINT,
            transparent::Utxo::new_pq(pq_coin(10_000, &script), Height(1), false),
        ),
    ]);

    let block = pq_spend_block(&network);
    let (result, requested) = check_proposal_with(&network, block.clone(), parent_coins).await;
    assert_eq!(result.map_err(|error| error.to_string()), Ok(block.hash()));
    assert_eq!(requested, [parent_outpoint(0), PARENT_PQ_OUTPOINT]);
}

/// Checks that block admission accepts the fixed signing context and rejects the former context.
#[tokio::test]
async fn signed_single_key_v7_spend_passes_block_proposal_admission() {
    let _init_guard = zakura_test::init();
    let network = mixed_network();
    let key = pq::bonsai::SigningKey::from_seed(
        pq::bonsai::KeyMode::Regular,
        &[3; pq::bonsai::SEED_BYTES],
    );
    let body = pq::single_key::body(pq::ParameterSet::Bonsai, &key.public_key()).unwrap();
    let spent_coin = pq_coin(100, &body);
    let spent_outpoint = parent_outpoint(0);

    let build_signed_spend = |context: &[u8]| {
        let mut tx = Transaction::V7Standard {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(100),
            inputs: Vec::new(),
            outputs: vec![transparent::Output {
                value: 90u64.try_into().unwrap(),
                lock_script: transparent::Script::new(&[0x51]),
            }],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 10.try_into().unwrap(),
                    fee: (-10).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: vec![transparent::PqInput {
                    outpoint: spent_outpoint,
                    sequence: 0,
                    unlock_script: transparent::Script::new(&[]),
                }],
                pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
                pq_outputs: Vec::new(),
            }),
        };
        let digest = tx
            .v7_pq_input_sighash(&[], &[spent_coin], HashType::ALL, 0)
            .unwrap();
        assert_eq!(
            hex::encode(digest.0),
            "c041239034b2cd42fce18fbdef495dcbb6f905d590ecd6fef174e3e2b1a84af1"
        );
        let sig = key.sign(&digest.0, context).unwrap();
        let mut unlock = push(&sig);
        unlock.extend(push(&body.0));
        let Transaction::V7Standard { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs[0].unlock_script = transparent::Script::new(&unlock);
        assert_eq!(
            hex::encode(tx.hash().0),
            "c588dc3e0f2615a3f8ff3ba96901fc0794c80f25c21ffecd8e7f24ac038cf37a"
        );
        tx
    };

    let build_block = |spend: Transaction| {
        let fees = 10;
        let subsidy = block_subsidy(MIXED_HEIGHT, &network, None).unwrap();
        let coinbase = v7_coinbase(&CoinbaseFields {
            height: MIXED_HEIGHT,
            subsidy,
            deposits: Vec::new(),
            coinbase_delta: i64::from(subsidy) - nsm_fee_contribution(fees),
            fee_delta: fees,
            nsm_delta: 0,
        });
        let mut block =
            Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
                .unwrap();
        block.transactions = vec![Arc::new(coinbase), Arc::new(spend)];
        Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
        block
    };

    let parent_coins = HashMap::from([(
        spent_outpoint,
        transparent::Utxo::new_pq(spent_coin, Height(1), false),
    )]);

    // Regtest-signed spend is admitted cleanly through SemanticBlockVerifier.
    let regtest_block = build_block(build_signed_spend(pq::output::SIGNING_CONTEXT));
    let (res, requested) =
        check_proposal_with(&network, regtest_block.clone(), parent_coins.clone()).await;
    assert_eq!(res.map_err(|e| e.to_string()), Ok(regtest_block.hash()));
    assert_eq!(requested, [spent_outpoint]);

    let bad_block = build_block(build_signed_spend(b"ZCASH/PQ/OUT/test\x00\x01"));
    let (res, _) = check_proposal_with(&network, bad_block, parent_coins).await;
    assert!(matches!(
        res,
        Err(VerifyBlockError::Transaction(TransactionError::Script(_)))
    ));
}

/// Builds a block at `height` with a v7 coinbase, a PQ funding transaction, and a signed PQ
/// spending transaction that consumes both a parent PQ coin and the same-block PQ coin.
fn pq_spend_block_at(network: &Network, height: Height) -> Block {
    let (key, script) = pq_signer();
    let fees = 3_000;
    let subsidy = block_subsidy(height, network, None).expect("the block has a subsidy");
    let coinbase = v7_coinbase(&CoinbaseFields {
        height,
        subsidy,
        deposits: Vec::new(),
        coinbase_delta: i64::from(subsidy) - nsm_fee_contribution(fees),
        fee_delta: fees,
        nsm_delta: 0,
    });
    let funding = v7_transaction(
        vec![spend(0)],
        Vec::new(),
        vec![anyone_can_spend(1_000)],
        vec![pq_coin(8_000, &script)],
        1_000,
    );
    let funded = transparent::OutPoint {
        hash: funding.hash(),
        index: 1,
    };
    let pq_input = |outpoint| transparent::PqInput {
        outpoint,
        sequence: u32::MAX,
        unlock_script: transparent::Script::new(&[]),
    };
    let mut spending = v7_transaction(
        Vec::new(),
        vec![pq_input(PARENT_PQ_OUTPOINT), pq_input(funded)],
        vec![anyone_can_spend(16_000)],
        Vec::new(),
        2_000,
    );
    let spent = [pq_coin(10_000, &script), pq_coin(8_000, &script)];
    let context = pq::output::SIGNING_CONTEXT;
    let unlock_scripts: Vec<_> = (0..spent.len())
        .map(|index| {
            let digest = spending
                .v7_pq_input_sighash(&[], &spent, HashType::ALL, index)
                .unwrap();
            let signature = key.sign(&digest.0, context).unwrap();
            let mut unlock_script = push(&signature);
            unlock_script.extend(push(&script.0));
            transparent::Script::new(&unlock_script)
        })
        .collect();
    let Transaction::V7Standard { v7_fields, .. } = &mut spending else {
        unreachable!()
    };
    for (input, unlock_script) in v7_fields.pq_inputs.iter_mut().zip(unlock_scripts) {
        input.unlock_script = unlock_script;
    }
    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..]).unwrap();
    block.transactions = [coinbase, funding, spending].map(Arc::new).to_vec();
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
    block
}

/// Exercises `SemanticBlockVerifier` (`Request::CheckProposal`) at the NU8 height `h` and
/// `h + 1`, and a devnet starting at NU8 height 1. PQ entries activate with NU8, so the
/// transaction verifier tests cover the rejection below `h`.
///
/// Properties: N-T5, PP-81.
#[tokio::test]
async fn block_proposal_pq_activation_boundaries_and_devnet_at_height_1() {
    let _init_guard = zakura_test::init();
    let (_, script) = pq_signer();
    let parent_coins = HashMap::from([
        (
            parent_outpoint(0),
            transparent::Utxo::new(anyone_can_spend(10_000), Height(1), false),
        ),
        (
            PARENT_PQ_OUTPOINT,
            transparent::Utxo::new_pq(pq_coin(10_000, &script), Height(1), false),
        ),
    ]);

    // h and h + 1: PQ block accepted through full SemanticBlockVerifier.
    let network = mixed_network();
    for height in [MIXED_HEIGHT, MIXED_HEIGHT.next().unwrap()] {
        let blk = pq_spend_block_at(&network, height);
        let (res, _) = check_proposal_with(&network, blk.clone(), parent_coins.clone()).await;
        assert_eq!(
            res.map_err(|e| e.to_string()),
            Ok(blk.hash()),
            "PQ block must pass at height {height:?}"
        );
    }

    // Devnet starting at NU8 height 1 accepts a PQ block at height 1.
    // Activating NU8 at height 1 implicitly activates NU6.1 at height 1 too, so follow
    // `local_genesis`: configure a zero-value P2SH lockbox disbursement and include that
    // zero-value output in height 1's v7 coinbase.
    let lockbox_addr = transparent::Address::from_script_hash(
        zakura_chain::parameters::NetworkKind::Testnet,
        [0x42; 20],
    );
    let devnet = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu8: Some(1),
            nu9: None,
            ..Default::default()
        },
        lockbox_disbursements: Some(vec![
            zakura_chain::parameters::testnet::ConfiguredLockboxDisbursement {
                address: lockbox_addr.to_string(),
                amount: Amount::zero(),
            },
        ]),
        test_nsm_reissuance_height: Some(Height(1_000)),
        ..Default::default()
    });
    let mut h1_block = pq_spend_block_at(&devnet, Height(1));
    let Transaction::V7Standard { outputs, .. } = Arc::make_mut(&mut h1_block.transactions[0])
    else {
        unreachable!("v7 coinbase")
    };
    outputs.push(transparent::Output {
        value: Amount::zero(),
        lock_script: lockbox_addr.script(),
    });
    Arc::make_mut(&mut h1_block.header).merkle_root = h1_block.transactions.iter().collect();
    let (h1_res, _) = check_proposal_with(&devnet, h1_block.clone(), parent_coins).await;
    assert_eq!(
        h1_res.map_err(|e| e.to_string()),
        Ok(h1_block.hash()),
        "devnet starting at NU8 height 1 must accept PQ block at height 1"
    );
}

/// Builds a legacy output script whose `Sigops::sigops()` count equals `count` exactly, using
/// `OP_CHECKMULTISIG` (20 sigops/byte) and `OP_CHECKSIG` (1 sigop/byte).
fn legacy_sigop_script(count: u32) -> transparent::Script {
    let multisigs = usize::try_from(count / 20).expect("count fits usize");
    let singles = usize::try_from(count % 20).expect("remainder fits usize");
    let mut bytes = vec![0xae; multisigs];
    bytes.extend(std::iter::repeat_n(0xac, singles));
    transparent::Script::new(&bytes)
}

/// Exercises the 20,000 block sigop limit end-to-end through `SemanticBlockVerifier`
/// (`Request::CheckProposal`) and the real `transaction::Verifier` with real signed Bonsai PQ
/// inputs: 1-of-1, 2-of-2, and 3-of-3 spends crossing 19,999 / 20,000 / 20,001; a 1-of-3
/// threshold input (budget 1 -> count 1); and a 25-opcode PQ script capped at 20 checks.
///
/// Properties: N-T4, PP-91, PP-92.
#[tokio::test]
async fn block_proposal_sigop_limit_counts_real_pq_inputs_at_19999_20000_and_20001() {
    use zcash_script::pq::{OP_CHECKPQSIG, OP_CHECKPQSIGVERIFY};

    let _init_guard = zakura_test::init();
    let network = mixed_network();
    let (key, single_body) = pq_signer();
    let key = Arc::new(key);
    let context = pq::output::SIGNING_CONTEXT;

    // Helper: builds a full block at MIXED_HEIGHT with a real signed PQ spend whose output
    // carries `legacy_sigops` legacy sigops and whose PQ input executes `body`.
    let check_case = |body: Code,
                      live_sigs: usize,
                      dummy_pushes: usize,
                      legacy_sigops: u32,
                      expected_pq_sigops: u32| {
        let network = network.clone();
        let key = key.clone();
        async move {
            let coin = pq_coin(10_000, &body);
            let fees = 1_000;
            let subsidy = block_subsidy(MIXED_HEIGHT, &network, None).unwrap();
            let coinbase = v7_coinbase(&CoinbaseFields {
                height: MIXED_HEIGHT,
                subsidy,
                deposits: Vec::new(),
                coinbase_delta: i64::from(subsidy) - nsm_fee_contribution(fees),
                fee_delta: fees,
                nsm_delta: 0,
            });
            let mut spend = v7_transaction(
                Vec::new(),
                vec![transparent::PqInput {
                    outpoint: PARENT_PQ_OUTPOINT,
                    sequence: u32::MAX,
                    unlock_script: transparent::Script::new(&[]),
                }],
                vec![
                    transparent::Output {
                        value: 1_000u64.try_into().unwrap(),
                        lock_script: legacy_sigop_script(legacy_sigops),
                    },
                    anyone_can_spend(8_000),
                ],
                Vec::new(),
                fees,
            );
            let digest = spend
                .v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0)
                .unwrap();
            let sig = key.sign(&digest.0, context).unwrap();
            let mut unlock = Vec::new();
            for _ in 0..live_sigs {
                unlock.extend(push(&sig));
            }
            for _ in 0..dummy_pushes {
                unlock.extend(push(&vec![0x00; zcash_script::pq::MAX_ARGUMENT_BYTES]));
            }
            unlock.extend(push(&body.0));
            let Transaction::V7Standard { v7_fields, .. } = &mut spend else {
                unreachable!()
            };
            v7_fields.pq_inputs[0].unlock_script = transparent::Script::new(&unlock);
            assert_eq!(spend.sigops(), legacy_sigops);
            assert_eq!(
                zakura_script::pq_input_sigop_count(&spend.pq_inputs()[0], &coin),
                expected_pq_sigops
            );

            let mut block =
                Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
                    .unwrap();
            block.transactions = vec![Arc::new(coinbase), Arc::new(spend)];
            Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();

            let parent_coins = HashMap::from([(
                PARENT_PQ_OUTPOINT,
                transparent::Utxo::new_pq(coin, Height(1), false),
            )]);
            check_proposal_with(&network, block, parent_coins).await.0
        }
    };

    // 1. 1-of-1, 2-of-2, and 3-of-3 real Bonsai spends paired with 19,998 legacy sigops:
    //    totals 19,999 (accept), 20,000 (accept), and 20,001 (reject).
    let pk_push = push(&key.public_key());
    let mut body_2_of_2 = pk_push.clone();
    body_2_of_2.push(OP_CHECKPQSIGVERIFY);
    body_2_of_2.extend_from_slice(&pk_push);
    body_2_of_2.push(OP_CHECKPQSIG);

    let mut body_3_of_3 = pk_push.clone();
    body_3_of_3.push(OP_CHECKPQSIGVERIFY);
    body_3_of_3.extend_from_slice(&body_2_of_2);

    check_case(single_body.clone(), 1, 0, 19_998, 1)
        .await
        .expect("19,998 legacy + 1 PQ = 19,999 sigops must pass");
    check_case(Code(body_2_of_2), 2, 0, 19_998, 2)
        .await
        .expect("19,998 legacy + 2 PQ = 20,000 sigops must pass");
    let over_3 = check_case(Code(body_3_of_3), 3, 0, 19_998, 3).await;
    assert!(
        matches!(
            over_3,
            Err(VerifyBlockError::Block {
                source: BlockError::TooManyTransparentSignatureOperations { sigops: 20_001, .. }
            })
        ),
        "19,998 legacy + 3 PQ = 20,001 sigops must reject: {over_3:?}"
    );

    // 2. Threshold 1-of-3 PQ input: 3 OP_CHECKPQSIG opcodes in the body, 1 real Bonsai signature
    //    -> CheckBudget = 1 -> counted as min(3, 1) = 1 sigop.
    let mut threshold_1_of_3 = vec![0x00, 0x63, OP_CHECKPQSIG, OP_CHECKPQSIG, 0x68];
    threshold_1_of_3.extend_from_slice(&single_body.0);
    check_case(Code(threshold_1_of_3.clone()), 1, 0, 19_999, 1)
        .await
        .expect("19,999 legacy + 1-of-3 PQ (1 check) = 20,000 sigops must pass");
    let over_threshold = check_case(Code(threshold_1_of_3), 1, 0, 20_000, 1).await;
    assert!(
        matches!(
            over_threshold,
            Err(VerifyBlockError::Block {
                source: BlockError::TooManyTransparentSignatureOperations { sigops: 20_001, .. }
            })
        ),
        "20,000 legacy + 1-of-3 PQ (1 check) = 20,001 sigops must reject: {over_threshold:?}"
    );

    // 3. 25 OP_CHECKPQSIG opcodes with budget 20 (1 real signature + 19 max-size filler pushes
    //    dropped before checking) -> capped at MAX_INPUT_CHECKS = 20 sigops.
    let mut body_25_ops = vec![0x6d; 9]; // 9 * OP_2DROP = 18 items
    body_25_ops.push(0x75); // OP_DROP = 19th filler
    body_25_ops.extend_from_slice(&[0x00, 0x63]); // OP_0 OP_IF
    body_25_ops.extend(std::iter::repeat_n(OP_CHECKPQSIG, 24));
    body_25_ops.push(0x68); // OP_ENDIF
    body_25_ops.extend_from_slice(&single_body.0);
    check_case(Code(body_25_ops.clone()), 1, 19, 19_980, 20)
        .await
        .expect("19,980 legacy + 25-opcode PQ capped at 20 = 20,000 sigops must pass");
    let over_cap = check_case(Code(body_25_ops), 1, 19, 19_981, 20).await;
    assert!(
        matches!(
            over_cap,
            Err(VerifyBlockError::Block {
                source: BlockError::TooManyTransparentSignatureOperations { sigops: 20_001, .. }
            })
        ),
        "19,981 legacy + 25-opcode PQ capped at 20 = 20,001 sigops must reject: {over_cap:?}"
    );
}

/// Checks null-prevout rejection in `pq_inputs` (with non-null neighbor outpoints), coinbase
/// PQ-input rejection, and that a coinbase PQ output cannot satisfy a required legacy funding
/// stream output.
///
/// Properties: N-T10, PP-89, PP-96.
#[tokio::test]
async fn v7_pq_null_prevout_coinbase_pq_input_and_funding_stream_isolation() {
    let _init_guard = zakura_test::init();
    let network = mixed_network();

    // 1. Non-coinbase v7 tx carrying OutPoint::NULL in pq_inputs fails quick checks before
    //    parent coin lookup, while nearest non-null neighbors pass the null-prevout check.
    let mut null_pq_block = pq_spend_block(&network);
    let Transaction::V7Standard { v7_fields, .. } =
        Arc::make_mut(&mut null_pq_block.transactions[2])
    else {
        unreachable!("third transaction is the PQ spend")
    };
    v7_fields.pq_inputs[0].outpoint = transparent::OutPoint::NULL;
    Arc::make_mut(&mut null_pq_block.header).merkle_root =
        null_pq_block.transactions.iter().collect();

    assert_eq!(
        check::coinbase_is_first(&null_pq_block).map(|_| ()),
        Err(BlockError::Transaction(
            TransactionError::NonCoinbaseHasNullPrevout
        ))
    );
    let (null_res, requested) = check_proposal_with(&network, null_pq_block, HashMap::new()).await;
    assert!(
        matches!(
            null_res,
            Err(VerifyBlockError::Block {
                source: BlockError::Transaction(TransactionError::NonCoinbaseHasNullPrevout),
            })
        ),
        "null prevout in pq_inputs must fail quick checks: {null_res:?}"
    );
    assert!(
        requested.is_empty(),
        "null prevout must fail before querying parent coins"
    );

    for neighbor in [
        transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([0; 32]),
            index: u32::MAX - 1,
        },
        transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([1; 32]),
            index: u32::MAX,
        },
    ] {
        let tx = v7_transaction(
            Vec::new(),
            vec![transparent::PqInput {
                outpoint: neighbor,
                sequence: u32::MAX,
                unlock_script: transparent::Script::new(&[]),
            }],
            vec![anyone_can_spend(1_000)],
            Vec::new(),
            0,
        );
        assert_eq!(
            crate::transaction::check::non_coinbase_has_no_null_prevout(&tx),
            Ok(()),
            "non-null neighbor {neighbor:?} must pass null-prevout check"
        );
    }

    // 2. Coinbase v7 tx carrying a PqInput fails coinbase_is_first and CheckProposal with
    //    CoinbaseHasTransparentInput before querying state.
    let mut cb_pq_in_block = pq_spend_block(&network);
    let Transaction::V7Standard { v7_fields, .. } =
        Arc::make_mut(&mut cb_pq_in_block.transactions[0])
    else {
        unreachable!("first transaction is the v7 coinbase")
    };
    v7_fields.pq_inputs.push(transparent::PqInput {
        outpoint: PARENT_PQ_OUTPOINT,
        sequence: u32::MAX,
        unlock_script: transparent::Script::new(&[]),
    });
    Arc::make_mut(&mut cb_pq_in_block.header).merkle_root =
        cb_pq_in_block.transactions.iter().collect();

    assert_eq!(
        check::coinbase_is_first(&cb_pq_in_block).map(|_| ()),
        Err(BlockError::Transaction(
            TransactionError::CoinbaseHasTransparentInput
        ))
    );
    let (cb_res, cb_requested) =
        check_proposal_with(&network, cb_pq_in_block, HashMap::new()).await;
    assert!(
        matches!(
            cb_res,
            Err(VerifyBlockError::Block {
                source: BlockError::Transaction(TransactionError::CoinbaseHasTransparentInput),
            })
        ),
        "v7 coinbase with pq_inputs must fail with CoinbaseHasTransparentInput: {cb_res:?}"
    );
    assert!(cb_requested.is_empty());

    // 3. A coinbase PQ output cannot satisfy a required transparent funding-stream output.
    let fs_addr = transparent::Address::from_script_hash(
        zakura_chain::parameters::NetworkKind::Testnet,
        [0x55; 20],
    );
    let fs_network = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu6_3: Some(1),
            nu7: Some(5),
            nu8: Some(6),
            nu9: None,
            ..Default::default()
        },
        funding_streams: Some(vec![ConfiguredFundingStreams {
            height_range: Some(HEIGHT..Height(100)),
            recipients: Some(vec![ConfiguredFundingStreamRecipient {
                receiver: FundingStreamReceiver::MajorGrants,
                numerator: 8,
                addresses: Some(vec![fs_addr.to_string(); 20]),
            }]),
        }]),
        ..Default::default()
    });
    let subsidy = block_subsidy(HEIGHT, &fs_network, Some(MAX_MONEY.try_into().unwrap())).unwrap();
    let fs_amount = funding_stream_values(HEIGHT, &fs_network, subsidy)
        .unwrap()
        .remove(&FundingStreamReceiver::MajorGrants)
        .expect("configured MajorGrants funding stream");
    let miner_amount = (subsidy - fs_amount).unwrap();

    let mut pq_only_cb = v7_coinbase(&CoinbaseFields {
        height: HEIGHT,
        subsidy,
        deposits: Vec::new(),
        coinbase_delta: i64::from(subsidy),
        fee_delta: 0,
        nsm_delta: 0,
    });
    let Transaction::V7Standard {
        outputs, v7_fields, ..
    } = &mut pq_only_cb
    else {
        unreachable!()
    };
    outputs[0].value = miner_amount;
    v7_fields.pq_outputs.push(transparent::PqOutput {
        value: fs_amount,
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [0x55; transparent::PQ_COMMITMENT_BYTES],
        },
    });

    let mut fs_block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..]).unwrap();
    fs_block.transactions = vec![Arc::new(pq_only_cb.clone())];
    Arc::make_mut(&mut fs_block.header).merkle_root = fs_block.transactions.iter().collect();
    assert_eq!(
        subsidy_is_valid(&fs_block, &fs_network, subsidy),
        Err(BlockError::Transaction(TransactionError::Subsidy(
            SubsidyError::FundingStreamNotFound
        ))),
        "a PQ coinbase output must not satisfy a required legacy funding stream output"
    );

    // Replacing the PQ output with the prescribed legacy P2SH output satisfies subsidy_is_valid.
    let Transaction::V7Standard {
        outputs, v7_fields, ..
    } = &mut pq_only_cb
    else {
        unreachable!()
    };
    v7_fields.pq_outputs.clear();
    outputs.push(transparent::Output::new(fs_amount, fs_addr.script()));
    fs_block.transactions = vec![Arc::new(pq_only_cb)];
    Arc::make_mut(&mut fs_block.header).merkle_root = fs_block.transactions.iter().collect();
    assert_eq!(
        subsidy_is_valid(&fs_block, &fs_network, subsidy),
        Ok(check::LockboxFlows::default())
    );
}

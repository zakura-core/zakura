//! From NU8, block templates have a [ZIP 248] v7 coinbase that the block rules accept.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use std::sync::Arc;

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::{
        merkle::{AuthDataRoot, Root},
        Block, Hash, Height,
    },
    parameters::{
        subsidy::{block_subsidy, miner_fee_share, FundingStreamReceiver, V7CoinbaseIssuance},
        testnet::{
            ConfiguredActivationHeights, ConfiguredFundingStreamRecipient,
            ConfiguredFundingStreams, RegtestParameters,
        },
        Network, NetworkKind, NetworkUpgrade,
    },
    serialization::{DateTime32, ZcashDeserializeInto, ZcashSerialize},
    transaction::{
        self,
        v7::{LockboxId, V7Fields, ValueDeltas},
        LockTime, Transaction, VerifiedUnminedTx,
    },
    transparent::{Input, OutPoint, Output, PqLock, PqOutput, PqParameters, Script},
    value_balance::ValueBalance,
    work::difficulty::{CompactDifficulty, ExpandedDifficulty, U256},
};
use zakura_script::Sigops;
use zakura_state::GetBlockTemplateChainInfo;
use zcash_address::{
    unified::{self, Encoding, PqReceiver, PqScheme, Receiver, Revision, Uitem},
    ToAddress, ZcashAddress,
};
use zcash_protocol::consensus::NetworkType;

use super::super::{
    coinbase_needs_proof, proposal::proposal_block_from_template, BlockTemplateResponse,
    MinerAddress, MinerParams,
};
use crate::config::mining::{self, default_miner_address, MinerAddressType};

/// The first height after NU8 activation.
const NU8_HEIGHT: Height = Height(6);

/// A Regtest network with NU7 at height 5, NU8 at [`NU8_HEIGHT`], and funding streams
/// into both lockboxes, so that a v7 coinbase states a nonzero deposit into each.
fn network() -> Network {
    Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu6_3: Some(1),
            nu7: Some(5),
            nu8: Some(NU8_HEIGHT.0),
            nu9: None,
            ..Default::default()
        },
        funding_streams: Some(vec![ConfiguredFundingStreams {
            height_range: Some(Height(1)..Height(100)),
            recipients: Some(vec![
                ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Deferred,
                    numerator: 12,
                    addresses: None,
                },
                ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Fdldf,
                    numerator: 8,
                    addresses: None,
                },
            ]),
        }]),
        ..Default::default()
    })
}

fn miner(network: &Network) -> MinerParams {
    MinerParams::new(
        network,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Regtest,
                [0x7e; 20],
            )),
            // The longest miner data, so the coinbase size check runs at its bound.
            extra_coinbase_data: Some(
                "x".repeat(mining::MAX_USER_COINBASE_DATA_LEN)
                    .try_into()
                    .expect("the data fits"),
            ),
            ..Default::default()
        },
    )
    .expect("the miner address is valid")
}

fn zatoshis(value: i64) -> Amount<NonNegative> {
    value.try_into().expect("valid amount")
}

fn delta(value: i64) -> Amount<NegativeAllowed> {
    value.try_into().expect("valid amount")
}

/// A verified v7 transfer that spends `fee + 10_000` zatoshis, pays 10_000 of them, and
/// states the rest as its fee.
fn v7_transfer(fee: i64) -> VerifiedUnminedTx {
    let spent = Output::new(zatoshis(fee + 10_000), Script::new(&[]));
    let transaction = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(100),
        inputs: vec![Input::PrevOut {
            outpoint: OutPoint {
                hash: transaction::Hash([1; 32]),
                index: 0,
            },
            unlock_script: Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![Output::new(zatoshis(10_000), Script::new(&[]))],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            recovery: None,
            value_deltas: ValueDeltas {
                transparent: delta(fee),
                fee: delta(-fee),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    };
    VerifiedUnminedTx::new(
        Arc::new(transaction).into(),
        zatoshis(fee),
        0,
        0,
        Arc::new(vec![spent]),
    )
    .expect("the fee pays for the transaction's actions")
}

/// The lock of the post-quantum receiver that [`pq_only_miner`] and [`mixed_miner`] hold.
const PQ_LOCK: PqLock = PqLock {
    parameters: PqParameters::Bonsai,
    commitment: [0x5a; 32],
};

/// Miner parameters for the Revision 2 Unified Address on `network` that holds
/// `receivers` and [`PQ_LOCK`]'s receiver.
fn pq_miner(network: &Network, receivers: Vec<Receiver>) -> MinerParams {
    let pq = Receiver::PqTransparent(PqReceiver::new(PqScheme::Bonsai, PQ_LOCK.commitment));
    let address = unified::Address::try_from_items(
        Revision::R2,
        receivers.into_iter().chain([pq]).map(Uitem::Data).collect(),
    )
    .expect("the receivers make a valid address")
    .encode(&NetworkType::Regtest);
    MinerParams::new(
        network,
        mining::Config {
            miner_address: Some(address.parse().expect("the encoded address parses")),
            ..Default::default()
        },
    )
    .expect("the miner address is valid")
}

/// A miner whose address holds only a post-quantum receiver.
fn pq_only_miner(network: &Network) -> MinerParams {
    pq_miner(network, Vec::new())
}

/// The default Regtest unified miner address, reduced to its Orchard receiver.
fn orchard_only_miner(network: &Network) -> MinerParams {
    let MinerAddress::Unified {
        orchard: Some(orchard),
        ..
    } = MinerAddress::decode(
        network,
        default_miner_address(NetworkKind::Regtest, &MinerAddressType::Unified),
    )
    .expect("the default unified address decodes")
    else {
        panic!("the default unified address has an Orchard receiver");
    };
    MinerParams::from(MinerAddress::Unified {
        orchard: Some(orchard),
        sapling: None,
        transparent: None,
        pq_transparent: None,
    })
}

/// A miner whose address holds an Orchard and a post-quantum receiver. Orchard is the only
/// receiver type that the address rules let a post-quantum receiver share an address with.
fn mixed_miner(network: &Network) -> MinerParams {
    let orchard_only = orchard_only_miner(network);
    let MinerAddress::Unified {
        orchard: Some(orchard),
        ..
    } = orchard_only.addr()
    else {
        unreachable!("the Orchard-only miner has an Orchard receiver");
    };
    pq_miner(
        network,
        vec![Receiver::Orchard(orchard.to_raw_address_bytes())],
    )
}

fn template(
    network: &Network,
    height: Height,
    mempool: Vec<VerifiedUnminedTx>,
) -> BlockTemplateResponse {
    template_for(network, &miner(network), height, mempool).expect("the template builds")
}

// The `expect`s check fixed test inputs, not the template that the caller checks.
#[allow(clippy::unwrap_in_result)]
fn template_for(
    network: &Network,
    miner: &MinerParams,
    height: Height,
    mempool: Vec<VerifiedUnminedTx>,
) -> Result<BlockTemplateResponse, zakura_consensus::error::TransactionError> {
    let chain_info = GetBlockTemplateChainInfo {
        value_pools: ValueBalance::zero(),
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        tip_height: height.previous().expect("the height is above genesis"),
        tip_hash: Hash([1; 32]),
        cur_time: DateTime32::from(1_654_008_617),
        min_time: DateTime32::from(1_654_008_606),
        max_time: DateTime32::from(1_654_008_728),
        chain_history_root: Some(zakura_chain::block::CHAIN_HISTORY_ACTIVATION_RESERVED.into()),
    };
    BlockTemplateResponse::new_internal(
        network,
        None,
        miner,
        &chain_info,
        "0".repeat(46).parse().expect("valid long poll ID"),
        mempool.into_iter().map(|tx| (0, tx)).collect(),
        None,
        None,
    )
}

/// Returns the block that `template` describes after checking that its roots commit to
/// its transactions, that the space the template reserves for the coinbase covers it, and
/// that its v7 coinbase balances and pays the subsidy and the `fee` the block's other
/// transactions pay as the block rules require.
fn valid_template_block(
    network: &Network,
    miner: &MinerParams,
    height: Height,
    fee: i64,
    template: &BlockTemplateResponse,
) -> Block {
    let block = proposal_block_from_template(template, None, network)
        .expect("the template's transactions decode");
    let coinbase = &block.transactions[0];

    let total = coinbase
        .value_pool_deltas()
        .expect("the coinbase is a v7 transaction")
        .into_iter()
        .map(|(_, value)| i64::from(value))
        .sum::<i64>();
    assert_eq!(total, 0, "the deltas balance");

    let reserved = crate::client::TransactionTemplate::coinbase_resource_usage(
        network, height, miner, None, None,
    )
    .expect("the coinbase's resource usage is known");
    assert!(coinbase.zcash_serialized_size() <= reserved.max_serialized_size);
    assert_eq!(reserved.sigops, coinbase.sigops());
    assert_eq!(
        reserved.shielded_action_counts,
        coinbase.shielded_action_counts()
    );

    assert_eq!(template.coinbase_txn.hash, coinbase.hash());
    assert_eq!(
        template.coinbase_txn.auth_digest,
        coinbase.auth_digest().unwrap()
    );
    assert_eq!(
        block.header.merkle_root,
        block.transactions.iter().collect::<Root>()
    );
    assert_eq!(
        template.default_roots.auth_data_root,
        block.transactions.iter().collect::<AuthDataRoot>()
    );

    let subsidy = block_subsidy(height, network, None).expect("the block has a subsidy");
    let deferred = zakura_consensus::subsidy_is_valid(&block, network, subsidy)
        .expect("the coinbase pays the funding streams");
    assert_eq!(
        zakura_consensus::miner_fees_are_valid(
            coinbase,
            height,
            zatoshis(fee),
            subsidy,
            deferred,
            network,
        ),
        Ok(())
    );
    block
}

/// The template's v7 coinbase states the amounts that the block rules expect, and its
/// block's roots commit to the v7 coinbase, both when its coinbase delta is positive
/// and when the ZIP 235 fee contribution makes it negative.
#[test]
fn template_coinbase_from_nu8_is_a_valid_v7_coinbase() {
    let _init_guard = zakura_test::init();
    let network = network();
    let height = (NU8_HEIGHT + 1).expect("valid height");

    for (fee, negative_coinbase_delta) in [(10_000, false), (5_000_000_000, true)] {
        let template = template(&network, height, vec![v7_transfer(fee)]);
        let block = valid_template_block(&network, &miner(&network), height, fee, &template);
        let coinbase = &block.transactions[0];

        let issuance = V7CoinbaseIssuance::new(
            height,
            &network,
            block_subsidy(height, &network, None).expect("the block has a subsidy"),
            zatoshis(fee),
        )
        .expect("the amounts are valid");
        let fields = coinbase
            .v7_fields()
            .expect("the coinbase is a v7 transaction");
        let bundle = fields
            .coinbase
            .as_ref()
            .expect("a v7 coinbase has a coinbase bundle");
        assert_eq!(coinbase.coinbase_height(), Some(height));
        assert!(coinbase.inputs().is_empty());
        assert!(bundle
            .coinbase_data()
            .starts_with(mining::ZAKURA_COINBASE_MARKER.as_bytes()));
        assert_eq!(bundle.block_subsidy(), issuance.block_subsidy);
        assert_eq!(
            bundle
                .lockbox_deposits()
                .iter()
                .map(|deposit| deposit.lockbox_id)
                .collect::<Vec<_>>(),
            [LockboxId::DEFERRED_POOL, LockboxId::FDLDF_POOL]
        );
        assert_eq!(bundle.lockbox_deposits(), issuance.lockbox_deposits);
        assert_eq!(
            fields.value_deltas.coinbase,
            issuance.coinbase_delta().unwrap()
        );
        assert_eq!(
            fields.value_deltas.coinbase < delta(0),
            negative_coinbase_delta
        );
        assert_eq!(fields.value_deltas.fee, delta(fee));

        // The template reports the miner's share of the fees as the coinbase's fee.
        assert_eq!(
            i64::from(template.coinbase_txn.fee),
            -i64::from(miner_fee_share(height, &network, zatoshis(fee)))
        );
    }
}

#[test]
fn template_coinbase_before_nu8_is_v6() {
    let _init_guard = zakura_test::init();
    let network = network();
    let height = (NU8_HEIGHT - 1).expect("valid height");

    let template = template(&network, height, Vec::new());
    let coinbase: Transaction = template
        .coinbase_txn
        .data
        .as_ref()
        .zcash_deserialize_into()
        .expect("the coinbase decodes");

    assert!(matches!(coinbase, Transaction::V6 { .. }));
    assert_eq!(coinbase.coinbase_height(), Some(height));
}

/// From NU8, a miner address's post-quantum receiver is paid the whole miner reward as
/// the coinbase's PQ output, without a proof, when the address holds only that receiver,
/// or an Orchard one too but the miner's Ironwood rewards are disabled. The block rules
/// accept the coinbase.
#[test]
fn template_coinbase_from_nu8_pays_the_pq_receiver() {
    let _init_guard = zakura_test::init();
    let network = network();
    let fee = 10_000;
    let mut mixed_without_ironwood = mixed_miner(&network);
    mixed_without_ironwood.disable_ironwood_rewards();

    for miner in [pq_only_miner(&network), mixed_without_ironwood] {
        assert!(!coinbase_needs_proof(&network, NU8_HEIGHT, &miner));
        let template = template_for(&network, &miner, NU8_HEIGHT, vec![v7_transfer(fee)])
            .expect("the template builds");
        let block = valid_template_block(&network, &miner, NU8_HEIGHT, fee, &template);
        let coinbase = &block.transactions[0];

        assert!(coinbase.ironwood_shielded_data().is_none());
        let [PqOutput { value, lock }] = coinbase.pq_outputs() else {
            panic!("the coinbase pays one PQ output");
        };
        assert_eq!(*lock, PQ_LOCK);
        let funding_streams = coinbase
            .outputs()
            .iter()
            .map(|output| i64::from(output.value()))
            .sum::<i64>();
        let fields = coinbase.v7_fields().expect("the coinbase is v7");
        assert_eq!(
            i64::from(*value) + funding_streams,
            -i64::from(fields.value_deltas.transparent),
            "the PQ output and the funding streams take the transparent delta",
        );
    }
}

/// An address with Orchard and post-quantum receivers is paid as an Orchard-only address
/// is, through Ironwood, both before and from NU8, because ZIP 316 prefers Orchard.
#[test]
fn mixed_address_prefers_its_orchard_receiver() {
    let _init_guard = zakura_test::init();
    let network = network();
    let mixed = mixed_miner(&network);
    let orchard_only = orchard_only_miner(&network);

    // Building an Ironwood coinbase takes a proof, so this compares the coinbase plans.
    for height in [(NU8_HEIGHT - 1).expect("valid height"), NU8_HEIGHT] {
        assert!(coinbase_needs_proof(&network, height, &mixed));
        let usage = |miner| {
            crate::client::TransactionTemplate::coinbase_resource_usage(
                &network, height, miner, None, None,
            )
            .expect("the coinbase's resource usage is known")
        };
        let (mixed, orchard_only) = (usage(&mixed), usage(&orchard_only));
        assert_eq!(mixed.max_serialized_size, orchard_only.max_serialized_size);
        assert_eq!(mixed.sigops, orchard_only.sigops);
        assert_eq!(
            mixed.shielded_action_counts,
            orchard_only.shielded_action_counts
        );
    }
}

/// Before NU8 no coinbase can pay a post-quantum receiver, so an address with only that
/// receiver, or an Orchard one too when Ironwood rewards are disabled, fails to build a
/// template.
#[test]
fn template_coinbase_before_nu8_cannot_pay_the_pq_receiver() {
    let _init_guard = zakura_test::init();
    let network = network();
    let height = (NU8_HEIGHT - 1).expect("valid height");
    let mut mixed_without_ironwood = mixed_miner(&network);
    mixed_without_ironwood.disable_ironwood_rewards();

    for miner in [pq_only_miner(&network), mixed_without_ironwood] {
        let error = template_for(&network, &miner, height, Vec::new())
            .expect_err("no coinbase before NU8 can pay a PQ receiver");
        assert!(
            error.to_string().contains("post-quantum receiver"),
            "got {error}"
        );
    }
}

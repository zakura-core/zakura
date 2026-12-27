//! Tests for ZIP-317 transaction selection for block template production

#![allow(clippy::unwrap_in_result)]

use zcash_transparent::address::TransparentAddress;

use zakura_chain::{
    amount::Amount,
    block::{Height, MAX_BLOCK_BYTES},
    parameters::Network,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction,
    transparent::{OutPoint, Output, Script},
};
use zakura_node_services::mempool::TransactionDependencies;
use zcash_transparent::coinbase::MAX_COINBASE_SCRIPT_LEN;

use crate::methods::types::{
    get_block_template::{MinerAddress, MinerParams},
    transaction::TransactionTemplate,
};

use super::{block_template_overhead_bytes, select_mempool_transactions};

/// Replaces `transaction`'s inner transaction with one that has exactly
/// `target_size` serialized bytes.
fn with_serialized_size(
    mut transaction: transaction::VerifiedUnminedTx,
    target_size: usize,
) -> transaction::VerifiedUnminedTx {
    let mut inner = transaction.transaction.transaction().as_ref().clone();
    inner
        .outputs_mut()
        .push(Output::new(Amount::zero(), Script::new(&[])));

    let base_size = inner.zcash_serialized_size();
    let mut script_size = target_size
        .checked_sub(base_size)
        .expect("the target size is larger than the test transaction");

    loop {
        inner
            .outputs_mut()
            .last_mut()
            .expect("the test added an output")
            .lock_script = Script::new(&vec![0; script_size]);

        let actual_size = inner.zcash_serialized_size();
        match actual_size.cmp(&target_size) {
            std::cmp::Ordering::Less => script_size += target_size - actual_size,
            std::cmp::Ordering::Greater => script_size -= actual_size - target_size,
            std::cmp::Ordering::Equal => break,
        }
    }

    transaction.transaction = inner.into();
    assert_eq!(transaction.transaction.size(), target_size);
    transaction
}

#[test]
fn reserves_network_specific_header_and_transaction_count_sizes() {
    let regtest = Network::new_regtest(Default::default());

    assert_eq!(block_template_overhead_bytes(&Network::Mainnet), 1_490);
    assert_eq!(block_template_overhead_bytes(&regtest), 180);
}

#[test]
fn selects_transaction_at_400_zatoshis_per_action() {
    let network = Network::Mainnet;
    let unmined_tx = network
        .unmined_transactions_in_blocks(..)
        .next()
        .expect("test network has an unmined transaction")
        .transaction;
    let actions = transaction::zip317::conventional_actions(unmined_tx.transaction());
    let miner_fee = Amount::try_from(i64::from(actions) * 400).expect("fee fits in amount");
    let verified_tx = transaction::VerifiedUnminedTx::new(
        unmined_tx,
        miner_fee,
        0,
        0,
        std::sync::Arc::new(Vec::new()),
    )
    .expect("transaction pays Zakura's conventional fee");
    assert!(verified_tx.pays_conventional_fee());
    assert_eq!(verified_tx.unpaid_actions, 0);

    let miner_params = MinerParams::from(MinerAddress::from(TransparentAddress::PublicKeyHash(
        [0x7e; 20],
    )));
    let selected = select_mempool_transactions(
        &network,
        Height(1_000_000),
        &miner_params,
        None,
        vec![verified_tx],
        TransactionDependencies::default(),
        None,
    )
    .expect("block template is valid");

    assert_eq!(selected.len(), 1);
}

#[test]
fn reserves_serialized_block_and_pool_tag_overhead() {
    let network = Network::Mainnet;
    let height = Height(1_000_000);
    let miner_params = MinerParams::from(MinerAddress::from(TransparentAddress::PublicKeyHash(
        [0x7e; 20],
    )));
    let coinbase_resources =
        TransactionTemplate::coinbase_resource_usage(&network, height, &miner_params, None, None)
            .expect("test coinbase resource usage is valid");
    let coinbase = TransactionTemplate::new_coinbase(
        &network,
        height,
        &miner_params,
        Amount::zero(),
        None,
        None,
    )
    .expect("test coinbase template is valid");
    let transaction: transaction::Transaction = coinbase
        .data
        .as_ref()
        .zcash_deserialize_into()
        .expect("test coinbase transaction is valid");
    let coinbase_script_len = transaction.inputs()[0]
        .coinbase_script()
        .expect("generated coinbase input has a canonical script")
        .len();
    assert_eq!(
        coinbase_resources.max_serialized_size,
        coinbase.data.as_ref().len() + MAX_COINBASE_SCRIPT_LEN - coinbase_script_len,
        "the resource estimate reserves the exact coinbase size plus pool tag space",
    );
    assert_eq!(coinbase_resources.sigops, coinbase.sigops);
    assert_eq!(
        coinbase_resources.shielded_action_counts,
        transaction.shielded_action_counts(),
    );

    let max_block_bytes = usize::try_from(MAX_BLOCK_BYTES).expect("fits in memory");
    let max_mempool_transaction_bytes = max_block_bytes
        - block_template_overhead_bytes(&network)
        - coinbase_resources.max_serialized_size;

    let template_transactions = |transaction_size| {
        let transaction = network
            .unmined_transactions_in_blocks(..)
            .next()
            .expect("test network has an unmined transaction");
        let transaction = with_serialized_size(transaction, transaction_size);

        select_mempool_transactions(
            &network,
            height,
            &miner_params,
            None,
            vec![transaction],
            TransactionDependencies::default(),
            None,
        )
        .expect("test coinbase template is valid")
    };

    assert_eq!(
        template_transactions(max_mempool_transaction_bytes).len(),
        1,
        "a transaction that exactly fills the safe block budget is selected",
    );
    assert!(
        template_transactions(max_mempool_transaction_bytes + 1).is_empty(),
        "a transaction that only fits when block overhead is omitted is rejected",
    );
}

#[test]
fn excludes_tx_with_unselected_dependencies() {
    let network = Network::Mainnet;
    let mut mempool_tx_deps = TransactionDependencies::default();

    let unmined_tx = network
        .unmined_transactions_in_blocks(..)
        .next()
        .expect("should not be empty");

    mempool_tx_deps.add(
        unmined_tx.transaction.id().mined_id(),
        vec![OutPoint::from_usize(transaction::Hash([0; 32]), 0)],
    );

    assert_eq!(
        select_mempool_transactions(
            &network,
            Height(1_000_000),
            &MinerParams::from(MinerAddress::from(TransparentAddress::PublicKeyHash(
                [0x7e; 20]
            ))),
            None,
            vec![unmined_tx],
            mempool_tx_deps,
            None,
        )
        .expect("test coinbase template is valid"),
        vec![],
        "should not select any transactions when dependencies are unavailable"
    );
}

#[test]
fn includes_tx_with_selected_dependencies() {
    let network = Network::Mainnet;
    let unmined_txs: Vec<_> = network.unmined_transactions_in_blocks(..).take(3).collect();

    let dependent_tx1 = unmined_txs.first().expect("should have 3 txns");
    let dependent_tx2 = unmined_txs.get(1).expect("should have 3 txns");
    let independent_tx_id = unmined_txs
        .get(2)
        .expect("should have 3 txns")
        .transaction
        .id()
        .mined_id();

    let mut mempool_tx_deps = TransactionDependencies::default();
    mempool_tx_deps.add(
        dependent_tx1.transaction.id().mined_id(),
        vec![OutPoint::from_usize(independent_tx_id, 0)],
    );
    mempool_tx_deps.add(
        dependent_tx2.transaction.id().mined_id(),
        vec![
            OutPoint::from_usize(independent_tx_id, 0),
            OutPoint::from_usize(transaction::Hash([0; 32]), 0),
        ],
    );

    let selected_txs = select_mempool_transactions(
        &network,
        Height(1_000_000),
        &MinerParams::from(MinerAddress::from(TransparentAddress::PublicKeyHash(
            [0x7e; 20],
        ))),
        None,
        unmined_txs.clone(),
        mempool_tx_deps.clone(),
        None,
    )
    .expect("test coinbase template is valid");

    assert_eq!(
        selected_txs.len(),
        2,
        "should select the independent transaction and 1 of the dependent txs, selected: {selected_txs:?}"
    );

    let selected_tx_by_id = |id| {
        selected_txs
            .iter()
            .find(|(_, tx)| tx.transaction.id().mined_id() == id)
    };

    let (dependency_depth, _) =
        selected_tx_by_id(independent_tx_id).expect("should select the independent tx");

    assert_eq!(
        *dependency_depth, 0,
        "should return a dependency depth of 0 for the independent tx"
    );

    let (dependency_depth, _) = selected_tx_by_id(dependent_tx1.transaction.id().mined_id())
        .expect("should select dependent_tx1");

    assert_eq!(
        *dependency_depth, 1,
        "should return a dependency depth of 1 for the dependent tx"
    );
}

/// Tests that block template selection respects the ZIP 218 shielded limits, so
/// a template cannot exceed a limit the block verifier enforces.
mod zip218_template_limits {
    use std::sync::Arc;

    use zakura_chain::{
        parameters::{
            testnet::{ConfiguredActivationHeights, Parameters},
            Network, NetworkUpgrade, GLOBAL_SHIELDED_BUDGET, ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
            SAPLING_BLOCK_IO_LIMIT, SPROUT_BLOCK_JOINSPLIT_LIMIT,
        },
        transaction::{
            arbitrary::{
                fake_v5_with_orchard_actions, fake_v5_with_sapling_outputs,
                fake_v6_with_orchard_and_ironwood_actions,
            },
            ShieldedActionCounts, Transaction, UnminedTx, VerifiedUnminedTx,
        },
    };

    use zcash_transparent::address::TransparentAddress;

    use crate::methods::types::get_block_template::MinerAddress;

    use super::{
        super::{BlockTemplateLimits, MinerParams},
        Height, TransactionTemplate,
    };

    /// A transaction that fills the Orchard limit leaves no room under the
    /// global budget for a single Sapling output, even though the Sapling
    /// per-pool limit is untouched.
    #[test]
    fn the_global_budget_bounds_selection_across_pools() {
        let mut limits = nu7_template_limits();

        let orchard_tx = verified_unmined_tx(fake_v5_with_orchard_actions(
            usize::try_from(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT).expect("the limit fits in usize"),
        ));
        let sapling_tx = verified_unmined_tx(fake_v5_with_sapling_outputs(1));

        assert!(
            limits.try_add(&orchard_tx),
            "Orchard actions exactly at the per-pool limit fit in an empty template"
        );
        assert!(
            !limits.try_add(&sapling_tx),
            "a Sapling output past the global budget must not be selected"
        );
    }

    /// Ironwood has its own per-pool capacity, which Orchard transactions do
    /// not consume.
    #[test]
    fn ironwood_actions_have_their_own_capacity() {
        let limit =
            usize::try_from(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT).expect("the limit fits in usize");
        let mut limits = nu7_template_limits();

        let over_limit_ironwood_tx = verified_unmined_tx(ironwood_tx(0, limit + 1));
        let at_limit_ironwood_tx = verified_unmined_tx(ironwood_tx(0, limit));

        assert!(
            !limits.try_add(&over_limit_ironwood_tx),
            "Ironwood actions past the Ironwood per-pool limit must not be selected"
        );
        assert!(
            limits.try_add(&at_limit_ironwood_tx),
            "Ironwood actions exactly at the per-pool limit fit in an empty template"
        );
        assert_eq!(limits.remaining_ironwood_actions, 0);
        assert_eq!(
            limits.remaining_orchard_actions, ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
            "Ironwood actions leave the Orchard per-pool capacity untouched"
        );
    }

    /// Orchard and Ironwood draw on one global budget, so a template cannot
    /// spend the per-pool capacity twice.
    #[test]
    fn orchard_and_ironwood_actions_share_the_global_budget() {
        let limit =
            usize::try_from(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT).expect("the limit fits in usize");
        let orchard_half = limit / 2;
        let mut limits = nu7_template_limits();

        let orchard_tx = verified_unmined_tx(fake_v5_with_orchard_actions(orchard_half));
        let over_budget_ironwood_tx = verified_unmined_tx(ironwood_tx(0, limit + 1 - orchard_half));
        let at_budget_ironwood_tx = verified_unmined_tx(ironwood_tx(0, limit - orchard_half));

        assert!(limits.try_add(&orchard_tx));
        assert!(
            !limits.try_add(&over_budget_ironwood_tx),
            "Ironwood actions past the remaining global budget must not be selected"
        );
        assert!(
            limits.try_add(&at_budget_ironwood_tx),
            "Ironwood actions that fill the remaining global budget fit"
        );
        assert_eq!(
            limits.remaining_shielded_cost,
            GLOBAL_SHIELDED_BUDGET - ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT
        );
    }

    /// The shielded limits only bind once ZIP 218 is active, so a pre-NU7
    /// template accepts a transaction that a post-NU7 template rejects.
    #[test]
    fn the_shielded_limits_only_bind_after_activation() {
        let network = nu7_activation_testnet(2);
        let over_limit_tx = verified_unmined_tx(fake_v5_with_orchard_actions(
            usize::try_from(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT + 1)
                .expect("the limit fits in usize"),
        ));

        let mut pre_activation = template_limits(&network, Height(1));
        assert!(
            pre_activation.try_add(&over_limit_tx),
            "the shielded limits are inactive below the NU7 activation height"
        );

        let mut post_activation = template_limits(&network, Height(2));
        assert!(
            !post_activation.try_add(&over_limit_tx),
            "Orchard actions above the per-block limit are rejected at NU7"
        );
    }

    /// A shielded coinbase output consumes the same block capacity as a
    /// shielded output in any other transaction.
    #[test]
    fn the_coinbase_consumes_shielded_capacity() {
        let network = nu7_activation_testnet(1);
        let limits = BlockTemplateLimits::remaining_shielded_limits(
            &network,
            Height(1),
            ShieldedActionCounts {
                sapling_ios: 1,
                ..Default::default()
            },
        );

        assert_eq!(limits.sapling_ios, SAPLING_BLOCK_IO_LIMIT - 1);
        assert_eq!(limits.cost, GLOBAL_SHIELDED_BUDGET - 1);
    }

    /// Coinbase Ironwood actions consume the Ironwood capacity and the global
    /// budget, and leave the Orchard capacity alone.
    #[test]
    fn the_coinbase_ironwood_actions_consume_ironwood_capacity() {
        let network = nu7_activation_testnet(1);
        let coinbase_counts = ironwood_tx(0, 2).shielded_action_counts();
        let limits =
            BlockTemplateLimits::remaining_shielded_limits(&network, Height(1), coinbase_counts);

        assert_eq!(
            limits.ironwood_actions,
            ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT - 2
        );
        assert_eq!(limits.orchard_actions, ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT);
        assert_eq!(limits.cost, GLOBAL_SHIELDED_BUDGET - 2);
    }

    fn ironwood_tx(orchard_actions: usize, ironwood_actions: usize) -> Arc<Transaction> {
        fake_v6_with_orchard_and_ironwood_actions(
            NetworkUpgrade::Nu7,
            orchard_actions,
            ironwood_actions,
        )
    }

    fn template_limits(network: &Network, height: Height) -> BlockTemplateLimits {
        let miner_params = MinerParams::from(MinerAddress::from(
            TransparentAddress::PublicKeyHash([0x7e; 20]),
        ));
        let coinbase_resources = TransactionTemplate::coinbase_resource_usage(
            network,
            height,
            &miner_params,
            None,
            None,
        )
        .expect("valid coinbase resource usage");

        BlockTemplateLimits::initial(network, height, coinbase_resources)
    }

    fn nu7_template_limits() -> BlockTemplateLimits {
        BlockTemplateLimits {
            remaining_bytes: usize::MAX,
            remaining_sigops: u32::MAX,
            remaining_unpaid_actions: u32::MAX,
            remaining_orchard_actions: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
            remaining_ironwood_actions: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
            remaining_sapling_ios: SAPLING_BLOCK_IO_LIMIT,
            remaining_sprout_joinsplits: SPROUT_BLOCK_JOINSPLIT_LIMIT,
            remaining_shielded_cost: GLOBAL_SHIELDED_BUDGET,
        }
    }

    fn nu7_activation_testnet(nu7_activation_height: u32) -> Network {
        Parameters::build()
            .with_slow_start_interval(Height(0))
            .with_activation_heights(ConfiguredActivationHeights {
                // The coinbase template hashes the transaction, which the
                // pre-Overwinter format does not support, so activate the
                // earlier upgrades from height 1.
                nu5: Some(1),
                nu7: Some(nu7_activation_height),
                ..Default::default()
            })
            .expect("activation heights are valid")
            .clear_funding_streams()
            .to_network()
            .expect("configured testnet is valid")
    }

    fn verified_unmined_tx(transaction: Arc<Transaction>) -> VerifiedUnminedTx {
        let unmined_tx = UnminedTx::from(transaction);
        let miner_fee = unmined_tx.conventional_fee();

        VerifiedUnminedTx::new(unmined_tx, miner_fee, 0, 0, Arc::new(Vec::new()))
            .expect("the fake transaction pays the conventional fee")
    }
}

#[test]
fn reserves_exact_46_bytes_for_bpv1_coinbase_null_data_at_block_limit() {
    use zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN;

    let network = Network::Mainnet;
    let height = Height(1_000_000);
    let miner_params = MinerParams::from(MinerAddress::from(TransparentAddress::PublicKeyHash(
        [0x7e; 20],
    )));

    let base_resources =
        TransactionTemplate::coinbase_resource_usage(&network, height, &miner_params, None, None)
            .expect("base coinbase resource usage");
    let bpv1_resources = TransactionTemplate::coinbase_resource_usage(
        &network,
        height,
        &miner_params,
        None,
        Some(BPV1_COMMITMENT_NULL_DATA_LEN),
    )
    .expect("bpv1 coinbase resource usage");

    assert_eq!(
        bpv1_resources.max_serialized_size - base_resources.max_serialized_size,
        46,
        "second audit #2: 35-byte OP_RETURN BP 01 C output adds exactly 46 serialized bytes"
    );

    // Compare actual serialized coinbase with 35-byte null data against the reservation!
    let dummy_payload = [0x42u8; BPV1_COMMITMENT_NULL_DATA_LEN];
    let coinbase_with_bpv1 = TransactionTemplate::new_coinbase(
        &network,
        height,
        &miner_params,
        Amount::zero(),
        None,
        Some(&dummy_payload),
    )
    .expect("coinbase with bpv1 null data");
    let tx: transaction::Transaction = coinbase_with_bpv1
        .data
        .as_ref()
        .zcash_deserialize_into()
        .expect("valid coinbase");
    let coinbase_script_len = tx.inputs()[0].coinbase_script().unwrap().len();
    assert_eq!(
        bpv1_resources.max_serialized_size,
        coinbase_with_bpv1.data.as_ref().len() + MAX_COINBASE_SCRIPT_LEN - coinbase_script_len,
        "exact byte reservation matches serialized coinbase + max miner tag headroom"
    );

    // Boundary check: a tx that fits WITHOUT BPv1 reservation (leaving 0 bytes spare)
    // MUST be excluded when BPv1's 46-byte reservation is active!
    let max_block_bytes = usize::try_from(MAX_BLOCK_BYTES).expect("fits in memory");
    let max_tx_with_bpv1 = max_block_bytes
        - block_template_overhead_bytes(&network)
        - bpv1_resources.max_serialized_size;
    let base_tx = network
        .unmined_transactions_in_blocks(..)
        .next()
        .expect("unmined tx");

    let fits_exact = select_mempool_transactions(
        &network,
        height,
        &miner_params,
        None,
        vec![with_serialized_size(base_tx.clone(), max_tx_with_bpv1)],
        TransactionDependencies::default(),
        Some(BPV1_COMMITMENT_NULL_DATA_LEN),
    )
    .expect("selection succeeds");
    assert_eq!(
        fits_exact.len(),
        1,
        "tx matching exact BPv1-reserved limit fits"
    );

    let exceeds_by_one = select_mempool_transactions(
        &network,
        height,
        &miner_params,
        None,
        vec![with_serialized_size(base_tx, max_tx_with_bpv1 + 1)],
        TransactionDependencies::default(),
        Some(BPV1_COMMITMENT_NULL_DATA_LEN),
    )
    .expect("selection succeeds");
    assert!(
        exceeds_by_one.is_empty(),
        "second audit #2: tx exceeding MAX_BLOCK_BYTES once 46-byte BPv1 output is added must not be selected"
    );
}

/// Transaction selection leaves out the transactions in a frozen pool, and the transactions that
/// depend on them.
#[test]
fn excludes_txs_in_frozen_pools() {
    use zakura_chain::{parameters::ShieldedPoolFreezes, shielded_pool::ShieldedPool::Sapling};

    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let height = Height(1_000_000);
    let unmined_txs: Vec<_> = network.unmined_transactions_in_blocks(..).collect();
    let uses_sapling = |tx: &&transaction::VerifiedUnminedTx| {
        tx.transaction.transaction().uses_shielded_pool(Sapling)
    };
    let sapling_tx = unmined_txs
        .iter()
        .find(uses_sapling)
        .expect("the test blocks have a Sapling transaction")
        .clone();
    let mut other_txs = unmined_txs.iter().filter(|tx| !uses_sapling(tx));
    let independent_tx = other_txs
        .next()
        .expect("the test blocks have transactions")
        .clone();
    let dependent_tx = other_txs
        .next()
        .expect("the test blocks have transactions")
        .clone();

    let mut mempool_tx_deps = TransactionDependencies::default();
    mempool_tx_deps.add(
        dependent_tx.transaction.id().mined_id(),
        vec![OutPoint::from_usize(
            sapling_tx.transaction.id().mined_id(),
            0,
        )],
    );

    let select = |freeze_height| {
        let mut miner_params = MinerParams::from(MinerAddress::from(
            TransparentAddress::PublicKeyHash([0x7e; 20]),
        ));
        miner_params.set_shielded_pool_freezes(
            ShieldedPoolFreezes::default().with_configured_height(Sapling, freeze_height),
        );
        let selected = select_mempool_transactions(
            &network,
            height,
            &miner_params,
            None,
            vec![
                sapling_tx.clone(),
                independent_tx.clone(),
                dependent_tx.clone(),
            ],
            mempool_tx_deps.clone(),
            None,
        )
        .expect("the transparent coinbase is valid");
        let mut ids: Vec<_> = selected
            .iter()
            .map(|(_, tx)| tx.transaction.id().mined_id())
            .collect();
        ids.sort();
        ids
    };
    let ids = |txs: &[&transaction::VerifiedUnminedTx]| {
        let mut ids: Vec<_> = txs
            .iter()
            .map(|tx| tx.transaction.id().mined_id())
            .collect();
        ids.sort();
        ids
    };

    assert_eq!(select(height), ids(&[&independent_tx]));
    assert_eq!(
        select(Height(height.0 + 1)),
        ids(&[&sapling_tx, &independent_tx, &dependent_tx])
    );
}

#[test]
fn excludes_orchard_txs_after_recovery_activates() {
    check_recovery_selection(false);
}

#[test]
fn excludes_sapling_txs_after_nu9_recovery_activates() {
    check_recovery_selection(true);
}

/// A stale snapshot can contain a closed-pool transaction and its descendants.
fn check_recovery_selection(sapling: bool) {
    use zakura_chain::parameters::testnet;

    let _init_guard = zakura_test::init();
    let height = Height(100);
    let unmined_txs: Vec<_> = Network::Mainnet
        .unmined_transactions_in_blocks(..)
        .filter(|tx| !tx.transaction.transaction().is_coinbase())
        .collect();
    let uses_pool = |tx: &&transaction::VerifiedUnminedTx| {
        let tx = tx.transaction.transaction();
        if sapling {
            tx.has_sapling_shielded_data()
                && !tx.has_orchard_shielded_data()
                && tx.joinsplit_count() == 0
        } else {
            tx.has_orchard_shielded_data()
        }
    };
    let pool_tx = unmined_txs
        .iter()
        .find(uses_pool)
        .expect("the test blocks have a transaction in the selected pool");
    let mut other_txs = unmined_txs.iter().filter(|tx| {
        let tx = tx.transaction.transaction();
        !tx.has_shielded_data()
    });
    let [independent_tx, child_tx, grandchild_tx] = std::array::from_fn(|_| {
        other_txs
            .next()
            .expect("the test blocks have other transactions")
    });

    let mut mempool_tx_deps = TransactionDependencies::default();
    for (parent, child) in [(pool_tx, child_tx), (child_tx, grandchild_tx)] {
        mempool_tx_deps.add(
            child.transaction.id().mined_id(),
            vec![OutPoint::from_usize(parent.transaction.id().mined_id(), 0)],
        );
    }

    let ids = |txs: &[&transaction::VerifiedUnminedTx]| {
        let mut ids: Vec<_> = txs
            .iter()
            .map(|tx| tx.transaction.id().mined_id())
            .collect();
        ids.sort();
        ids
    };
    let all = [pool_tx, independent_tx, child_tx, grandchild_tx];
    let select = |parameters| {
        let selected = select_mempool_transactions(
            &Network::new_configured_testnet(parameters),
            height,
            &MinerParams::from(MinerAddress::from(TransparentAddress::PublicKeyHash(
                [0x7e; 20],
            ))),
            sapling.then(Amount::zero),
            all.map(Clone::clone).to_vec(),
            mempool_tx_deps.clone(),
            None,
        )
        .expect("the transparent coinbase is valid");
        let selected: Vec<_> = selected.iter().map(|(_, tx)| tx).collect();
        ids(&selected)
    };

    let regtest = || {
        testnet::Parameters::new_regtest(
            testnet::ConfiguredActivationHeights {
                nu9: sapling.then_some(1),
                ..Default::default()
            }
            .into(),
        )
        .expect("the default Regtest parameters are valid")
    };
    let activating_at = |activation| {
        regtest()
            .with_recovery_activation_height(activation)
            .expect("these are Regtest parameters")
    };
    if sapling {
        let before_nu9 = testnet::Parameters::new_regtest(
            testnet::ConfiguredActivationHeights {
                nu8: Some(1),
                nu9: Some(height.0 + 1),
                ..Default::default()
            }
            .into(),
        )
        .unwrap()
        .with_recovery_activation_height(height)
        .unwrap();
        assert_eq!(select(before_nu9), ids(&all));
    }
    assert_eq!(select(regtest()), ids(&all));
    assert_eq!(select(activating_at(Height(height.0 + 1))), ids(&all));
    assert_eq!(select(activating_at(height)), ids(&[independent_tx]));
    assert_eq!(
        select(activating_at(Height(height.0 - 1))),
        ids(&[independent_tx])
    );
}

/// A NU9 v7 transaction whose Ironwood bundle has two actions, with 1,600-byte opaque payloads
/// entries when `opaque_payloads` is set. Its proof and signatures are placeholders.
fn ironwood_v7_tx(opaque_payloads: bool) -> transaction::UnminedTx {
    use proptest::{
        prelude::any,
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };
    use zakura_chain::{
        ironwood,
        orchard::{self, tree},
        parameters::NetworkUpgrade,
        primitives::Halo2Proof,
        transaction::{
            v7::{V7Fields, ValueDeltas},
            LockTime, Transaction,
        },
    };

    let action = any::<ironwood::Action>()
        .new_tree(&mut TestRunner::deterministic())
        .expect("the action strategy creates a value")
        .current();
    let actions: Vec<_> = (0..2)
        .map(|_| ironwood::AuthorizedAction {
            action: action.clone(),
            spend_auth_sig: [0u8; 64].into(),
        })
        .collect();
    let mut bundle = ironwood::ShieldedData::new(
        orchard::Flags::ENABLE_SPENDS,
        Amount::zero(),
        tree::Root::default(),
        Halo2Proof(vec![0; 7264]),
        actions.try_into().expect("two actions"),
        [0u8; 64].into(),
    );
    if opaque_payloads {
        bundle = bundle
            .with_opaque_payloads(
                ironwood::OpaquePayloads::from_payloads([[0xd1; 1600], [0xd2; 1600]])
                    .expect("valid entries"),
            )
            .expect("one entry per action");
    }
    std::sync::Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu9,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(zakura_chain::transaction::v7::PoolBundle::Standard(
            Box::new(bundle),
        )),
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas::default(),
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    })
    .into()
}

/// The unpaid actions that the block template checks, and the fee-weight ratio that the
/// mempool keeps with each transaction, count the payload chunks of a `(4, 2)` bundle:
/// four for each 1,600-byte entry.
///
/// Paying the marginal fee for its two actions, a `(4, 0)` transaction is selected, while
/// the `(4, 2)` one has eight unpaid actions, a fifth of the ratio, and is left out of the
/// template, as the mempool would refuse it. Paying for its chunks too, it is selected.
#[test]
fn template_selection_counts_payload_chunks() {
    use transaction::{
        zip317::{self, MARGINAL_FEE},
        VerifiedUnminedTx,
    };

    let base = ironwood_v7_tx(false);
    let opaque_payloads = ironwood_v7_tx(true);
    assert_eq!(zip317::conventional_actions(base.transaction()), 2);
    assert_eq!(
        zip317::conventional_actions(opaque_payloads.transaction()),
        10
    );

    let verify = |tx: &transaction::UnminedTx, fee: u64| {
        VerifiedUnminedTx::new(
            tx.clone(),
            Amount::try_from(fee).expect("a small fee"),
            0,
            0,
            std::sync::Arc::new(Vec::new()),
        )
    };
    let miner_params = MinerParams::from(MinerAddress::from(TransparentAddress::PublicKeyHash(
        [0x7e; 20],
    )));
    let network = Network::new_regtest(
        zakura_chain::parameters::testnet::ConfiguredActivationHeights {
            nu8: Some(1),
            nu9: Some(100),
            ..Default::default()
        }
        .into(),
    );
    let select = |net: &Network, height: Height, txs: Vec<transaction::VerifiedUnminedTx>| {
        let selected = select_mempool_transactions(
            net,
            height,
            &miner_params,
            Some(Amount::zero()),
            txs,
            TransactionDependencies::default(),
            None,
        )
        .expect("block template is valid");
        selected
            .into_iter()
            .map(|(_, tx)| tx.transaction.id().mined_id())
            .collect::<Vec<_>>()
    };

    // Each pays the marginal fee for its two actions.
    let per_action = 2 * MARGINAL_FEE;
    let paid_base = verify(&base, per_action).expect("the base transaction pays its fee");
    assert_eq!(paid_base.unpaid_actions, 0);
    assert_eq!(paid_base.fee_weight_ratio, 1.0);
    assert_eq!(
        verify(&opaque_payloads, per_action).err(),
        Some(zip317::Error::UnpaidActions),
        "the mempool refuses the opaque payload transaction",
    );
    // The same transaction with the counts the mempool computes for it.
    let fee = Amount::try_from(per_action).expect("a small fee");
    let underpaid = VerifiedUnminedTx {
        transaction: opaque_payloads.clone(),
        miner_fee: fee,
        legacy_sigop_count: 0,
        p2sh_sigop_count: 0,
        fee_weight_ratio: zip317::conventional_fee_weight_ratio(&opaque_payloads, fee),
        conventional_actions: zip317::conventional_actions(opaque_payloads.transaction()),
        unpaid_actions: zip317::unpaid_actions(&opaque_payloads, fee),
        time: None,
        height: None,
        spent_outputs: std::sync::Arc::new(Vec::new()),
    };
    assert_eq!(underpaid.unpaid_actions, 8);
    assert_eq!(underpaid.fee_weight_ratio, 0.2);
    assert_eq!(
        select(&network, Height(100), vec![underpaid, paid_base.clone()]),
        [base.id().mined_id()]
    );

    // Paying for the chunks too, the opaque payload transaction is selected beside the other.
    let paid_opaque_payloads = verify(&opaque_payloads, 10 * MARGINAL_FEE)
        .expect("the opaque payload transaction pays its fee");
    assert_eq!(paid_opaque_payloads.unpaid_actions, 0);
    assert_eq!(paid_opaque_payloads.fee_weight_ratio, 1.0);
    for (net, height) in [
        (&network, Height(99)),
        (&Network::Mainnet, Height(1_000_000)),
    ] {
        assert!(select(net, height, vec![paid_opaque_payloads.clone()]).is_empty());
    }
    assert_eq!(
        select(&network, Height(100), vec![paid_opaque_payloads, paid_base]),
        [opaque_payloads.id().mined_id(), base.id().mined_id()]
    );
}

#[test]
fn recovery_snapshot_waits_for_both_nu9_and_recovery() {
    use zakura_chain::{
        parameters::{testnet, ShieldedPoolFreezes},
        shielded_pool::ShieldedPool::{Ironwood, Orchard, Sapling},
    };
    let _init_guard = zakura_test::init();
    let cases = [
        (include_bytes!("../../../../../../zakura-chain/src/transaction/v7/tests/ironwood-joinsplit-2x2.bin").as_slice(), None),
        (include_bytes!("../../../../../../zakura-chain/src/transaction/v7/tests/sapling-recovery.bin").as_slice(), Some(Sapling)),
        (include_bytes!("../../../../../../zakura-chain/src/transaction/v7/tests/orchard-recovery.bin").as_slice(), Some(Orchard)),
    ];
    for (bytes, source) in cases {
        let tx: transaction::Transaction = bytes.zcash_deserialize_into().unwrap();
        let fee = transaction::zip317::conventional_fee(&tx);
        let payment =
            transaction::VerifiedUnminedTx::new(tx.into(), fee, 0, 0, Default::default()).unwrap();
        let select = |nu9, recovery, freeze| {
            let mut miner = MinerParams::from(MinerAddress::from(
                TransparentAddress::PublicKeyHash([0x7e; 20]),
            ));
            if let Some(pool) = freeze {
                miner.set_shielded_pool_freezes(
                    ShieldedPoolFreezes::default().with_configured_height(pool, Height(100)),
                );
            }
            let params = testnet::Parameters::new_regtest(
                testnet::ConfiguredActivationHeights {
                    nu8: Some(1),
                    nu9: Some(nu9),
                    ..Default::default()
                }
                .into(),
            )
            .unwrap()
            .with_recovery_activation_height(Height(recovery))
            .unwrap();
            select_mempool_transactions(
                &Network::new_configured_testnet(params),
                Height(100),
                &miner,
                Some(Amount::zero()),
                vec![payment.clone()],
                TransactionDependencies::default(),
                None,
            )
            .unwrap()
            .len()
        };
        assert_eq!(select(101, 100, None), 0);
        assert_eq!(select(100, 101, None), 0);
        assert_eq!(select(100, 100, None), 1);
        for pool in [Sapling, Orchard, Ironwood] {
            let allowed = pool != Ironwood && source != Some(pool);
            assert_eq!(select(99, 99, Some(pool)), usize::from(allowed));
        }
    }
}

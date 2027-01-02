//! Tests for types and functions for the `getblocktemplate` RPC.

mod nsm_fees;
mod v7_coinbase;

use anyhow::anyhow;
use std::iter;
use zakura_chain::amount::{self, Amount};

use zcash_script::script::Evaluable;

use zakura_chain::parameters::testnet::ConfiguredFundingStreamRecipient;

use zakura_chain::{
    block::Height,
    local_genesis::generate_local_testnet_with_funded_keys,
    miner_mesh::{GatewayId, MinerMeshCommitment},
    parameters::{
        subsidy::FundingStreamReceiver::{Deferred, Ecc, MajorGrants, ZcashFoundation},
        testnet::{self, ConfiguredActivationHeights, ConfiguredFundingStreams},
        Network, NetworkUpgrade,
    },
    primitives::zcash_note_encryption::decrypts_successfully,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::Transaction,
    transparent,
};
use zakura_script::Sigops;

use crate::client::TransactionTemplate;
use crate::config::mining::{default_miner_address, MinerAddressType};

use super::{MinerAddress, MinerParams, TemplatePreparationQueue};

#[test]
fn template_rejection_targets_work_and_ignores_old_parents() {
    let parent = zakura_chain::block::Hash([1; 32]);
    let next_parent = zakura_chain::block::Hash([2; 32]);
    let mut state = super::TemplateRejections::default();
    state.set_parent(parent);
    state.mark_prepared(parent, "new");
    assert!(state.reject(parent, "old"));
    assert!(state.contains("old"));
    assert!(!state.contains("new"));
    assert!(state.is_prepared("new"));
    assert!(!state.is_prepared("unknown"));
    assert!(!state.withdrawn("new"));
    assert!(state.withdrawn("unknown"));
    assert!(!state.reject(parent, "old"));
    assert_eq!(state.revision, 1);
    state.set_parent(next_parent);
    assert!(!state.needs_fallback());
    assert!(!state.is_prepared("new"));
    assert!(!state.reject(parent, "late"));
    assert_eq!(state.revision, 1);
    assert!(state.reject(next_parent, "new"));
    assert_eq!(state.revision, 2);
}

#[test]
fn template_rejection_storage_fails_closed_at_capacity() {
    let parent = zakura_chain::block::Hash([1; 32]);
    let mut state = super::TemplateRejections::default();
    state.set_parent(parent);
    for id in 0..100 {
        state.reject(parent, &id.to_string());
    }
    assert_eq!(state.rejected.len(), 64);
    assert!(state.contains("unknown"));
    assert!(state.needs_fallback());
}

#[test]
fn prepared_template_tracking_keeps_new_recovery_work_at_capacity() {
    let parent = zakura_chain::block::Hash([1; 32]);
    let mut state = super::TemplateRejections::default();
    state.set_parent(parent);
    state.reject(parent, "invalid");
    for id in 0..100 {
        state.mark_prepared(parent, &id.to_string());
    }
    assert_eq!(state.prepared.len(), 64);
    assert!(!state.withdrawn("99"));
    assert!(state.withdrawn("0"));
}

#[tokio::test]
async fn template_rejection_retains_notifications_for_late_subscribers() {
    let parent = zakura_chain::block::Hash([1; 32]);
    let mut state = super::TemplateRejections::default();
    state.set_parent(parent);
    let sender = tokio::sync::watch::channel(state).0;
    let mut early = sender.subscribe();
    sender.send_if_modified(|state| state.reject(parent, "work"));
    tokio::time::timeout(std::time::Duration::from_secs(1), early.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(early.borrow_and_update().contains("work"));
    assert!(sender.subscribe().borrow().contains("work"));
}

#[test]
fn template_preparation_queue_keeps_the_latest_pending_template() {
    let queue = TemplatePreparationQueue::<u8>::default();

    let (first, mut worker) = queue.enqueue(1).expect("an idle queue admits a worker");
    assert_eq!(first, 1);
    assert!(queue.enqueue(2).is_none());
    assert!(queue.enqueue(3).is_none());
    assert_eq!(worker.next(), Some(3));
    assert_eq!(worker.next(), None);
}

/// A loop that ends without taking its next template still releases the worker slot.
///
/// Every exit releases it, including a `break` or a panic: `running` staying set would stop the
/// node ever preparing another template.
#[test]
fn a_dropped_preparation_worker_releases_the_queue() {
    let queue = TemplatePreparationQueue::<u8>::default();

    let (_first, worker) = queue.enqueue(1).expect("an idle queue admits a worker");
    assert!(queue.enqueue(2).is_none());
    drop(worker);

    let (next, _worker) = queue
        .enqueue(3)
        .expect("a released queue admits the next worker");
    assert_eq!(next, 3, "the discarded loop's pending template is not run");
}

/// Tests transparent coinbase generation at every configured Sapling-and-later
/// network upgrade activation.
#[test]
fn transparent_coinbase() -> anyhow::Result<()> {
    let regtest = testnet::Parameters::build()
        .with_slow_start_interval(Height::MIN)
        .with_activation_heights(ConfiguredActivationHeights {
            overwinter: Some(1),
            sapling: Some(2),
            blossom: Some(3),
            heartwood: Some(4),
            canopy: Some(5),
            nu5: Some(6),
            nu6: Some(7),
            nu6_1: Some(8),
            nu6_3: Some(9),
            ..Default::default()
        })?
        .with_funding_streams(vec![
            ConfiguredFundingStreams {
                height_range: Some(Height(5)..Height(7)),
                recipients: Some(vec![
                    ConfiguredFundingStreamRecipient::new_for(Ecc),
                    ConfiguredFundingStreamRecipient::new_for(ZcashFoundation),
                    ConfiguredFundingStreamRecipient::new_for(MajorGrants),
                ]),
            },
            ConfiguredFundingStreams {
                height_range: Some(Height(7)..Height(100)),
                recipients: Some(vec![
                    ConfiguredFundingStreamRecipient::new_for(MajorGrants),
                    ConfiguredFundingStreamRecipient {
                        receiver: Deferred,
                        numerator: 12,
                        addresses: None,
                    },
                ]),
            },
        ])
        .to_network()?;

    for net in Network::iter().chain(iter::once(regtest)) {
        let miner_params = MinerParams::from(
            MinerAddress::decode(
                &net,
                default_miner_address(net.kind(), &MinerAddressType::Transparent),
            )
            .ok_or(anyhow!("hard-coded transparent address must be valid"))?,
        );

        for nu in NetworkUpgrade::iter().filter(|nu| nu >= &NetworkUpgrade::Sapling) {
            if let Some(height) = nu.activation_height(&net) {
                let transaction = coinbase_transaction(&net, height, &miner_params)?;
                assert_coinbase_resource_usage(&net, height, &miner_params, &transaction)?;
                assert!(transaction.sapling_outputs().next().is_none());
                assert!(transaction.orchard_shielded_data().is_none());
                assert!(transaction.ironwood_shielded_data().is_none());
            }
        }
    }

    Ok(())
}

/// A gateway ID made of `OP_CHECKSIG` bytes: if the pushed ID were ever read as
/// script, the coinbase's signature operation count would be wrong.
const GATEWAY_ID: [u8; 20] = [0xac; 20];

/// A miner that announces a gateway pays the same outputs as one that does not,
/// then names the gateway in one more output that takes 34 bytes of the block.
#[test]
fn announcing_coinbase_names_the_gateway_in_one_extra_output() -> anyhow::Result<()> {
    let commitment = MinerMeshCommitment::new(GatewayId::from_bytes(GATEWAY_ID));

    for net in Network::iter() {
        let quiet = MinerParams::from(
            MinerAddress::decode(
                &net,
                default_miner_address(net.kind(), &MinerAddressType::Transparent),
            )
            .ok_or(anyhow!("hard-coded transparent address must be valid"))?,
        );
        let mut announcing = quiet.clone();
        announcing.set_mesh_commitment(commitment);

        for nu in NetworkUpgrade::iter().filter(|nu| nu >= &NetworkUpgrade::Sapling) {
            let Some(height) = nu.activation_height(&net) else {
                continue;
            };
            let quiet_tx = coinbase_transaction(&net, height, &quiet)?;
            let announcing_tx = coinbase_transaction(&net, height, &announcing)?;

            assert_eq!(
                MinerMeshCommitment::from_coinbase_outputs(quiet_tx.outputs()),
                None,
            );
            assert_eq!(
                MinerMeshCommitment::from_coinbase_outputs(announcing_tx.outputs()),
                Some(commitment),
            );

            let (last, paid) = announcing_tx
                .outputs()
                .split_last()
                .expect("an announcing coinbase has the commitment output");
            assert_eq!(last, &commitment.to_output());
            assert_eq!(paid, quiet_tx.outputs());

            assert_coinbase_resource_usage(&net, height, &announcing, &announcing_tx)?;
            assert_eq!(
                TransactionTemplate::coinbase_resource_usage(
                    &net,
                    height,
                    &announcing,
                    None,
                    None
                )?
                .max_serialized_size,
                TransactionTemplate::coinbase_resource_usage(&net, height, &quiet, None, None)?
                    .max_serialized_size
                    + 34,
            );

            // A BPv1 commitment beside the gateway takes 46 more bytes, within the size the
            // template reserves for it, and the gateway output stays last.
            let bpv1 = [0x42; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN];
            let both_tx = TransactionTemplate::new_coinbase(
                &net,
                height,
                &announcing,
                Amount::zero(),
                None,
                Some(&bpv1),
            )?
            .data()
            .as_ref()
            .zcash_deserialize_into::<Transaction>()?;
            assert_eq!(both_tx.outputs().last(), Some(&commitment.to_output()));
            assert_eq!(
                both_tx.zcash_serialized_size(),
                announcing_tx.zcash_serialized_size() + 46
            );
            assert_eq!(
                TransactionTemplate::coinbase_resource_usage(
                    &net,
                    height,
                    &announcing,
                    None,
                    Some(bpv1.len())
                )?
                .max_serialized_size,
                TransactionTemplate::coinbase_resource_usage(
                    &net,
                    height,
                    &announcing,
                    None,
                    None
                )?
                .max_serialized_size
                    + 46,
            );
        }
    }

    Ok(())
}

/// A coinbase that carries both a BPv1 commitment and a miner mesh output puts
/// them last, the BPv1 output first, after every paid output.
#[test]
fn coinbase_puts_the_bpv1_output_before_the_miner_mesh_output() -> anyhow::Result<()> {
    use zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN;

    let mesh = MinerMeshCommitment::new(GatewayId::from_bytes(GATEWAY_ID));
    let mut bpv1_payload = [0x42; BPV1_COMMITMENT_NULL_DATA_LEN];
    bpv1_payload[..3].copy_from_slice(b"BP\x01");
    // `OP_RETURN`, then a push of the 35-byte payload.
    let bpv1_script = [&[0x6a, 0x23][..], &bpv1_payload].concat();
    let bpv1_output =
        transparent::Output::new(Amount::zero(), transparent::Script::new(&bpv1_script));

    for net in Network::iter() {
        let quiet = MinerParams::from(
            MinerAddress::decode(
                &net,
                default_miner_address(net.kind(), &MinerAddressType::Transparent),
            )
            .ok_or(anyhow!("hard-coded transparent address must be valid"))?,
        );
        let mut announcing = quiet.clone();
        announcing.set_mesh_commitment(mesh);

        for nu in NetworkUpgrade::iter().filter(|nu| nu >= &NetworkUpgrade::Sapling) {
            let Some(height) = nu.activation_height(&net) else {
                continue;
            };
            let paid = coinbase_transaction(&net, height, &quiet)?;
            let both = TransactionTemplate::new_coinbase(
                &net,
                height,
                &announcing,
                Amount::zero(),
                None,
                Some(&bpv1_payload),
            )?
            .data()
            .as_ref()
            .zcash_deserialize_into::<Transaction>()?;

            let [paid_outputs @ .., bpv1, last] = both.outputs() else {
                panic!("the coinbase holds the BPv1 and miner mesh outputs");
            };
            assert_eq!(paid_outputs, paid.outputs(), "{net:?} {nu:?}");
            assert_eq!(bpv1, &bpv1_output, "{net:?} {nu:?}");
            assert_eq!(last, &mesh.to_output(), "{net:?} {nu:?}");
        }
    }

    Ok(())
}

/// The coinbase built for a local testnet's activation block must include the
/// network's configured zero-value lockbox marker output, so a mining node
/// can produce a block that satisfies the one-time ZIP-271 disbursement rule.
#[test]
fn local_genesis_activation_coinbase_includes_lockbox_marker() -> anyhow::Result<()> {
    let generated = generate_local_testnet_with_funded_keys(
        vec!["alice".to_string(), "bob".to_string()],
        Default::default(),
    )
    .map_err(|error| anyhow!(error.to_string()))?;
    let net = generated.network;
    let height = NetworkUpgrade::Nu6_3
        .activation_height(&net)
        .expect("the default local network activates NU6.3");
    let miner_params = MinerParams::from(
        MinerAddress::decode(
            &net,
            default_miner_address(net.kind(), &MinerAddressType::Transparent),
        )
        .ok_or(anyhow!("hard-coded address must be valid"))?,
    );
    let transaction =
        TransactionTemplate::new_coinbase(&net, height, &miner_params, Amount::zero(), None, None)?
            .data()
            .as_ref()
            .zcash_deserialize_into::<Transaction>()?;
    let lockbox_disbursements = net.lockbox_disbursements(height);
    let [(lockbox_address, lockbox_amount)] = lockbox_disbursements.as_slice() else {
        return Err(anyhow!("local network must have one lockbox marker"));
    };
    let lockbox_output = transparent::Output::new(*lockbox_amount, lockbox_address.script());

    assert!(transaction.outputs().contains(&lockbox_output));

    Ok(())
}

/// The Zakura marker is always prepended, and `extra_coinbase_data` can't exceed
/// the limit.
#[test]
fn coinbase_tag_and_limit() {
    use zakura_chain::transaction::v7::MAX_COINBASE_DATA_LEN;
    use zcash_address::ZcashAddress;
    use zcash_transparent::coinbase::{MAX_COINBASE_HEIGHT_LEN, MAX_COINBASE_SCRIPT_LEN};

    use crate::config::mining::{
        Config, ExtraCoinbaseData, MAX_USER_COINBASE_DATA_LEN, ZAKURA_COINBASE_MARKER,
        ZAKURA_COINBASE_SEPARATOR,
    };

    // `ExtraCoinbaseData` accepts data up to the limit and rejects one byte over. Its
    // `Deserialize` impl delegates here, so an oversized `mining.extra_coinbase_data`
    // makes the config fail to load and the node refuse to start.
    assert!(ExtraCoinbaseData::try_from("x".repeat(MAX_USER_COINBASE_DATA_LEN)).is_ok());
    assert!(ExtraCoinbaseData::try_from("x".repeat(MAX_USER_COINBASE_DATA_LEN + 1)).is_err());
    assert_eq!(
        MAX_USER_COINBASE_DATA_LEN
            + ZAKURA_COINBASE_MARKER.len()
            + ZAKURA_COINBASE_SEPARATOR.len()
            + 2
            + MAX_COINBASE_HEIGHT_LEN,
        MAX_COINBASE_SCRIPT_LEN,
        "the configured data limit must reserve the worst-case height and OP_PUSHDATA1 bytes"
    );

    let net = Network::Mainnet;
    let params_for = |net: &Network, extra: Option<ExtraCoinbaseData>| {
        let addr: ZcashAddress = default_miner_address(net.kind(), &MinerAddressType::Transparent)
            .parse()
            .expect("default miner address parses");
        MinerParams::new(
            net,
            Config {
                miner_address: Some(addr),
                extra_coinbase_data: extra,
                ..Default::default()
            },
        )
    };
    let params = |extra: Option<ExtraCoinbaseData>| params_for(&net, extra);

    // The marker is prepended whether or not `extra_coinbase_data` is set, so every
    // block Zakura builds is tagged. Without extra data, the coinbase data is exactly
    // the marker.
    let untagged = params(None).expect("valid config");
    let untagged = untagged.data().as_ref().expect("marker is always present");
    assert_eq!(
        untagged.value().as_slice(),
        ZAKURA_COINBASE_MARKER.as_bytes()
    );

    // With extra data, the marker and separator precede it.
    let tag = ExtraCoinbaseData::try_from("/pool/".to_string()).expect("within the limit");
    let tagged = params(Some(tag)).expect("valid config");
    let tagged = tagged.data().as_ref().expect("marker is always present");
    assert_eq!(
        tagged.value().as_slice(),
        [ZAKURA_COINBASE_MARKER, ZAKURA_COINBASE_SEPARATOR, "/pool/"]
            .concat()
            .as_bytes()
    );

    // Exercise the invariant behind `MinerParams::new`'s `expect` through the
    // real coinbase builder at the maximum supported Zakura height.
    let max_tag = ExtraCoinbaseData::try_from("x".repeat(MAX_USER_COINBASE_DATA_LEN))
        .expect("maximum-length tag is valid");
    let max_coinbase = |net: &Network| {
        let max_params =
            params_for(net, Some(max_tag.clone())).expect("maximum-length tag fits miner params");
        TransactionTemplate::new_coinbase(
            net,
            Height::MAX,
            &max_params,
            Amount::zero(),
            // NU7 is active at the maximum height, so the ZIP 234 subsidy needs a
            // parent NSM value balance.
            Some(Amount::zero()),
            None,
        )
        .expect("maximum-length tag fits a coinbase transaction")
        .data()
        .as_ref()
        .zcash_deserialize_into::<Transaction>()
        .expect("maximum-length coinbase transaction deserializes")
    };

    // NU8 is active on Mainnet at the maximum height, so the tag goes in the v7 coinbase data.
    let v7_coinbase = max_coinbase(&net);
    let coinbase_data = v7_coinbase
        .v7_coinbase()
        .expect("Mainnet builds a v7 coinbase after NU8")
        .coinbase_data();
    assert!(coinbase_data.len() <= MAX_COINBASE_DATA_LEN);

    // A network without NU8 puts it in the transparent coinbase script, after the
    // worst-case height.
    let without_nu8 = Network::new_regtest(testnet::RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu7: Some(1),
            ..Default::default()
        },
        ..Default::default()
    });
    let coinbase_script = max_coinbase(&without_nu8).inputs()[0]
        .coinbase_script()
        .expect("built coinbase input has a canonical script");
    assert!(
        coinbase_script.len() <= MAX_COINBASE_SCRIPT_LEN,
        "maximum-length configured tag must keep the coinbase script within consensus limits"
    );
}

/// Internal miners that share a miner address must still search different work.
///
/// Each node runs one solver thread starting from the same nonce. Two nodes that build
/// a template for the same parent in the same second therefore repeat each other's
/// Equihash attempts unless their headers differ. A distinct `extra_coinbase_data`
/// changes the coinbase script. A V5 txid excludes scripts, so the merkle root stays
/// equal; the header still differs through the authorizing-data root that NU5 block
/// commitments bind.
#[test]
fn distinct_coinbase_tags_give_shared_address_miners_distinct_work() {
    use zcash_address::ZcashAddress;

    use crate::config::mining::{Config, ExtraCoinbaseData};

    let net = Network::new_default_testnet();
    let addr: ZcashAddress = default_miner_address(net.kind(), &MinerAddressType::Transparent)
        .parse()
        .expect("default miner address parses");
    let height = Height(4_420_700);
    let coinbase_auth_digest = |tag: Option<&str>| {
        let params = MinerParams::new(
            &net,
            Config {
                miner_address: Some(addr.clone()),
                extra_coinbase_data: tag
                    .map(|tag| ExtraCoinbaseData::try_from(tag.to_string()).expect("short tag")),
                internal_miner: true,
                ..Default::default()
            },
        )
        .expect("valid miner config");
        TransactionTemplate::new_coinbase(&net, height, &params, Amount::zero(), None, None)
            .expect("coinbase builds")
            .data()
            .as_ref()
            .zcash_deserialize_into::<Transaction>()
            .expect("coinbase deserializes")
            .auth_digest()
            .expect("a V5 or later coinbase has an authorizing-data digest")
    };

    assert_eq!(
        coinbase_auth_digest(None),
        coinbase_auth_digest(None),
        "untagged miners sharing an address build identical coinbase transactions",
    );
    assert_ne!(
        coinbase_auth_digest(Some("nu7-us")),
        coinbase_auth_digest(Some("nu7-eu"))
    );
    assert_ne!(
        coinbase_auth_digest(Some("nu7-us")),
        coinbase_auth_digest(None)
    );
}

/// A configured unified address with a malformed shielded receiver is rejected when the
/// miner parameters are built, instead of panicking or failing later during coinbase
/// construction.
///
/// The unified decoder checks only receiver typecodes and lengths, so this is the input
/// shape behind
/// [GHSA-c8w6-x74f-vmg3](https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-c8w6-x74f-vmg3).
#[test]
fn miner_params_reject_malformed_unified_receivers() {
    use zcash_address::{
        unified::{Address as UnifiedAddress, Encoding, Receiver},
        ZcashAddress,
    };
    use zcash_protocol::consensus::NetworkType;

    use crate::config::mining;

    // 0xFF * 32 is not a canonical Jubjub `pk_d`, so this Sapling receiver does not decode.
    let mut bad_sapling = [0u8; 43];
    bad_sapling[..11].copy_from_slice(&[0x11; 11]);
    bad_sapling[11..].copy_from_slice(&[0xFF; 32]);

    for receivers in [
        vec![Receiver::Sapling(bad_sapling), Receiver::P2pkh([0x7e; 20])],
        vec![Receiver::Orchard([0xFF; 43]), Receiver::P2pkh([0x7e; 20])],
    ] {
        let unified = UnifiedAddress::try_from_items(
            zcash_address::unified::Revision::R0,
            receivers
                .into_iter()
                .map(zcash_address::unified::Uitem::Data)
                .collect(),
        )
        .expect("unified container construction does not validate receiver bytes");
        let miner_address: ZcashAddress = unified
            .encode(&NetworkType::Main)
            .parse()
            .expect("the encoded unified address parses");

        let result = MinerParams::new(
            &Network::Mainnet,
            mining::Config {
                miner_address: Some(miner_address),
                ..Default::default()
            },
        );
        assert!(
            matches!(result, Err(super::MinerParamsError::InvalidAddr(_))),
            "malformed unified receivers must be rejected, got {result:?}",
        );
    }
}

/// A Revision 2 `tu` address is refused as the miner address when it holds only a
/// post-quantum receiver of a scheme consensus doesn't define, which no coinbase can pay,
/// or when it carries an expiry, which the node cannot enforce against the blocks it
/// mines. A Bonsai-only address is accepted, so a node can be configured with one before
/// NU8.
#[test]
fn miner_params_accept_bonsai_only_and_reject_unpayable_or_expiring_tu_addresses() {
    use zcash_address::{
        unified::{
            Address as UnifiedAddress, Encoding, MetadataItem, PqReceiver, PqScheme, Receiver,
            Revision, Uitem,
        },
        ZcashAddress,
    };
    use zcash_protocol::consensus::NetworkType;

    use crate::config::mining;

    let pq_only = |scheme| {
        vec![Uitem::Data(Receiver::PqTransparent(PqReceiver::new(
            scheme, [0x5a; 32],
        )))]
    };
    let expiring_p2pkh = vec![
        Uitem::Data(Receiver::P2pkh([0x7e; 20])),
        Uitem::Metadata(MetadataItem::ExpiryHeight(1_000_000)),
    ];
    let bonsai_only = MinerAddress::Unified {
        orchard: None,
        sapling: None,
        transparent: None,
        pq_transparent: Some(transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [0x5a; 32],
        }),
    };

    for (items, accepted) in [
        (pq_only(PqScheme::Bonsai), Some(bonsai_only)),
        (pq_only(PqScheme::Unknown(0x7f)), None),
        (expiring_p2pkh, None),
    ] {
        let unified = UnifiedAddress::try_from_items(Revision::R2, items)
            .expect("the containers are valid Revision 2 addresses");
        let encoded = unified.encode(&NetworkType::Main);
        assert!(encoded.starts_with("tu1"), "got {encoded}");
        let miner_address: ZcashAddress = encoded.parse().expect("the encoded address parses");

        let result = MinerParams::new(
            &Network::Mainnet,
            mining::Config {
                miner_address: Some(miner_address),
                ..Default::default()
            },
        );
        match accepted {
            Some(expected) => {
                assert_eq!(result.expect("the address is accepted").addr(), &expected)
            }
            None => assert!(
                matches!(result, Err(super::MinerParamsError::InvalidAddr(_))),
                "the address must be refused as a miner address, got {result:?}",
            ),
        }
    }
}

/// The node logs why it refuses a configured miner address, instead of starting without
/// miner parameters silently.
#[test]
fn handler_logs_a_refused_miner_address() {
    use zakura_chain::chain_sync_status::MockSyncStatus;
    use zakura_node_services::BoxError;
    use zakura_test::{log_capture::LogCapture, mock_service::MockService};
    use zcash_address::{
        unified::{Address as UnifiedAddress, Encoding, MetadataItem, Receiver, Revision, Uitem},
        ZcashAddress,
    };
    use zcash_protocol::consensus::NetworkType;

    use crate::config::mining;

    let _init_guard = zakura_test::init();
    let logs = LogCapture::new();

    let expiring_p2pkh = UnifiedAddress::try_from_items(
        Revision::R2,
        vec![
            Uitem::Data(Receiver::P2pkh([0x6c; 20])),
            Uitem::Metadata(MetadataItem::ExpiryHeight(1_000_001)),
        ],
    )
    .expect("the container is a valid Revision 2 address");
    let miner_address: ZcashAddress = expiring_p2pkh
        .encode(&NetworkType::Main)
        .parse()
        .expect("the encoded address parses");

    let verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let handler = super::GetBlockTemplateHandler::new(
        &Network::Mainnet,
        mining::Config {
            miner_address: Some(miner_address),
            ..Default::default()
        },
        verifier,
        MockSyncStatus::default(),
        None,
    );

    assert!(handler.miner_params().is_none());
    assert!(logs.contains("refused the configured mining.miner_address"));
}

/// Sapling payouts fail explicitly, including from NU8 where ZIP 219 makes them invalid,
/// and unified addresses use transparent receivers before Ironwood activation.
#[test]
fn coinbase_addresses_without_sapling() -> anyhow::Result<()> {
    let net = shielded_coinbase_testnet();
    let sapling_params = MinerParams::from(
        MinerAddress::decode(
            &net,
            default_miner_address(net.kind(), &MinerAddressType::Sapling),
        )
        .expect("hard-coded Sapling miner address is valid"),
    );
    let unified_params = MinerParams::from(
        MinerAddress::decode(
            &net,
            default_miner_address(net.kind(), &MinerAddressType::Unified),
        )
        .expect("hard-coded unified miner address is valid"),
    );
    let sapling_receiver = match sapling_params.addr() {
        MinerAddress::Sapling(addr) => *addr,
        _ => unreachable!(),
    };
    let sapling_only_unified = MinerParams::from(MinerAddress::Unified {
        orchard: None,
        sapling: Some(sapling_receiver),
        transparent: None,
        pq_transparent: None,
    });
    for upgrade in [
        NetworkUpgrade::Sapling,
        NetworkUpgrade::Canopy,
        NetworkUpgrade::Nu5,
        NetworkUpgrade::Nu6_2,
        NetworkUpgrade::Nu6_3,
        // ZIP 219 forbids Sapling coinbase outputs from NU8.
        NetworkUpgrade::Nu8,
    ] {
        let height = upgrade
            .activation_height(&net)
            .expect("test network activation height is configured");
        for params in [&sapling_params, &sapling_only_unified] {
            let error = coinbase_transaction(&net, height, params).unwrap_err();
            assert!(error
                .to_string()
                .contains("Sapling coinbase construction is not supported"));
            let error =
                TransactionTemplate::coinbase_resource_usage(&net, height, params, None, None)
                    .err()
                    .expect("resource planning rejects unsupported payouts too");
            assert!(error
                .to_string()
                .contains("Sapling coinbase construction is not supported"));
        }

        if upgrade < NetworkUpgrade::Nu6_3 {
            let tx = coinbase_transaction(&net, height, &unified_params)?;
            assert_coinbase_resource_usage(&net, height, &unified_params, &tx)?;
            assert!(tx.sapling_outputs().next().is_none());
            assert!(tx.orchard_shielded_data().is_none());
            assert!(tx.ironwood_shielded_data().is_none());
            let receiver = match unified_params.addr() {
                MinerAddress::Unified {
                    transparent: Some(addr),
                    ..
                } => addr,
                _ => unreachable!(),
            };
            let script = receiver.script().to_bytes();
            assert!(tx
                .outputs()
                .iter()
                .any(|output| output.lock_script.as_raw_bytes() == script));
        }
    }
    Ok(())
}

/// With Ironwood rewards disabled, a NU6.3 coinbase pays the unified address's
/// transparent receiver without a proof, and an address without one fails.
#[test]
fn disabled_ironwood_rewards_pay_the_transparent_receiver() -> anyhow::Result<()> {
    let net = shielded_coinbase_testnet();
    let height = NetworkUpgrade::Nu6_3
        .activation_height(&net)
        .expect("NU6.3 activation height is configured");
    let mut params = MinerParams::from(
        MinerAddress::decode(
            &net,
            default_miner_address(net.kind(), &MinerAddressType::Unified),
        )
        .expect("hard-coded unified miner address is valid"),
    );
    assert!(super::coinbase_needs_proof(&net, height, &params));

    params.disable_ironwood_rewards();
    assert!(!super::coinbase_needs_proof(&net, height, &params));
    let tx = coinbase_transaction(&net, height, &params)?;
    assert_coinbase_resource_usage(&net, height, &params, &tx)?;
    assert!(tx.ironwood_shielded_data().is_none());
    let script = params
        .addr()
        .transparent_receiver()
        .expect("the hard-coded unified address has a transparent receiver")
        .script()
        .to_bytes();
    assert!(tx
        .outputs()
        .iter()
        .any(|output| output.lock_script.as_raw_bytes() == script));

    let MinerAddress::Unified { orchard, .. } = params.addr() else {
        unreachable!("the hard-coded unified address decodes as unified");
    };
    let mut orchard_only = MinerParams::from(MinerAddress::Unified {
        orchard: *orchard,
        sapling: None,
        transparent: None,
        pq_transparent: None,
    });
    orchard_only.disable_ironwood_rewards();
    assert!(coinbase_transaction(&net, height, &orchard_only).is_err());
    Ok(())
}

/// From an Ironwood freeze height, a coinbase pays the unified address's transparent receiver
/// without a proof, and an address without one fails. Below it, the coinbase still pays
/// Ironwood.
#[test]
fn frozen_ironwood_pool_pays_the_transparent_receiver() -> anyhow::Result<()> {
    use zakura_chain::{parameters::ShieldedPoolFreezes, shielded_pool::ShieldedPool};

    let net = shielded_coinbase_testnet();
    let below_freeze = NetworkUpgrade::Nu6_3
        .activation_height(&net)
        .expect("NU6.3 activation height is configured");
    let freeze_height = (below_freeze + 1).expect("the height is valid");
    let freezes = ShieldedPoolFreezes::default()
        .with_configured_height(ShieldedPool::Ironwood, freeze_height);
    let mut params = MinerParams::from(
        MinerAddress::decode(
            &net,
            default_miner_address(net.kind(), &MinerAddressType::Unified),
        )
        .expect("hard-coded unified miner address is valid"),
    );
    params.set_shielded_pool_freezes(freezes);

    assert!(super::coinbase_needs_proof(&net, below_freeze, &params));
    assert!(!super::coinbase_needs_proof(&net, freeze_height, &params));
    let tx = coinbase_transaction(&net, freeze_height, &params)?;
    assert!(tx.ironwood_shielded_data().is_none());
    let script = params
        .addr()
        .transparent_receiver()
        .expect("the hard-coded unified address has a transparent receiver")
        .script()
        .to_bytes();
    assert!(tx
        .outputs()
        .iter()
        .any(|output| output.lock_script.as_raw_bytes() == script));

    let MinerAddress::Unified { orchard, .. } = params.addr() else {
        unreachable!("the hard-coded unified address decodes as unified");
    };
    let mut orchard_only = MinerParams::from(MinerAddress::Unified {
        orchard: *orchard,
        sapling: None,
        transparent: None,
        pq_transparent: None,
    });
    orchard_only.set_shielded_pool_freezes(freezes);
    let error = coinbase_transaction(&net, freeze_height, &orchard_only)
        .expect_err("the address has no receiver outside the frozen pool");
    assert!(
        error.to_string().contains("the Ironwood pool is frozen"),
        "{error}"
    );

    // Only a v7 coinbase, from NU8, can pay a post-quantum transparent receiver instead.
    let nu8 = NetworkUpgrade::Nu8
        .activation_height(&net)
        .expect("NU8 activation height is configured");
    assert!(freeze_height < nu8);
    let orchard_and_pq = MinerAddress::Unified {
        orchard: *orchard,
        sapling: None,
        transparent: None,
        pq_transparent: Some(zakura_chain::transparent::PqLock {
            parameters: zakura_chain::transparent::PqParameters::Bonsai,
            commitment: [0x5a; 32],
        }),
    };
    assert!(!orchard_and_pq.has_transparent_coinbase_receiver_at(&net, freeze_height));
    assert!(orchard_and_pq.has_transparent_coinbase_receiver_at(&net, nu8));
    assert!(params
        .addr()
        .has_transparent_coinbase_receiver_at(&net, freeze_height));
    Ok(())
}

/// Once recovery is active, a coinbase pays the unified address's transparent receiver without a
/// proof, and an address without one fails. One block earlier, it still pays Ironwood.
#[test]
fn active_recovery_pays_the_transparent_receiver() -> anyhow::Result<()> {
    let activation = Height(100);
    let net = Network::new_configured_testnet(
        testnet::Parameters::new_regtest(
            ConfiguredActivationHeights {
                nu9: Some(1),
                ..Default::default()
            }
            .into(),
        )?
        .with_recovery_activation_height(activation)
        .expect("these are Regtest parameters"),
    );
    let address = MinerAddress::decode(
        &net,
        default_miner_address(net.kind(), &MinerAddressType::Unified),
    )
    .expect("hard-coded unified miner address is valid");
    let MinerAddress::Unified { orchard, .. } = address else {
        unreachable!("the hard-coded unified address decodes as unified");
    };
    let params = MinerParams::from(address);
    let before = Height(activation.0 - 1);
    assert!(super::coinbase_needs_proof(&net, before, &params));
    assert!(!super::coinbase_needs_proof(&net, activation, &params));

    let coinbase = |params: &MinerParams| {
        TransactionTemplate::new_coinbase(
            &net,
            activation,
            params,
            Amount::zero(),
            Some(Amount::zero()),
            None,
        )
    };
    let tx = coinbase(&params)?
        .data()
        .as_ref()
        .zcash_deserialize_into::<Transaction>()?;
    assert!(!tx.has_standard_ironwood_bundle());
    let script = params
        .addr()
        .transparent_receiver()
        .expect("the hard-coded unified address has a transparent receiver")
        .script()
        .to_bytes();
    assert!(tx
        .outputs()
        .iter()
        .any(|output| output.lock_script.as_raw_bytes() == script));

    let orchard_only = MinerParams::from(MinerAddress::Unified {
        orchard,
        sapling: None,
        transparent: None,
        pq_transparent: None,
    });
    let error = coinbase(&orchard_only).expect_err("the address only has a closed receiver");
    assert!(error.to_string().contains("recovery is active"), "{error}");
    Ok(())
}

/// Tests Ironwood coinbase construction with a real proof.
///
/// Run with `--release` because it generates a shielded proof.
#[test]
#[ignore]
fn shielded_coinbase_paths() -> anyhow::Result<()> {
    let net = shielded_coinbase_testnet();
    let height = NetworkUpgrade::Nu6_3
        .activation_height(&net)
        .expect("NU6.3 activation height is configured");
    let params = MinerParams::from(
        MinerAddress::decode(
            &net,
            default_miner_address(net.kind(), &MinerAddressType::Unified),
        )
        .expect("hard-coded unified miner address is valid"),
    );
    let tx = coinbase_transaction(&net, height, &params)?;
    assert_coinbase_resource_usage(&net, height, &params, &tx)?;
    assert!(tx.ironwood_shielded_data().is_some());
    assert!(tx.sapling_outputs().next().is_none());
    assert!(tx.orchard_shielded_data().is_none());
    Ok(())
}

/// A v7 coinbase with an Ironwood reward, a transparent funding stream output, a lockbox
/// deposit and fees encodes every part that the reservation counts, so the reservation is
/// exact apart from the coinbase data it leaves unused.
///
/// Run with `--release` because it generates a shielded proof.
#[test]
#[ignore]
fn v7_shielded_coinbase_with_every_part_fills_its_reservation() -> anyhow::Result<()> {
    use zakura_chain::transaction::v7::MAX_COINBASE_DATA_LEN;

    let nu8 = Height(12);
    let net = testnet::Parameters::build()
        .with_slow_start_interval(Height::MIN)
        .with_activation_heights(ConfiguredActivationHeights {
            overwinter: Some(1),
            sapling: Some(2),
            blossom: Some(3),
            heartwood: Some(4),
            canopy: Some(5),
            nu5: Some(6),
            nu6: Some(7),
            nu6_1: Some(8),
            nu6_2: Some(9),
            nu6_3: Some(10),
            nu7: Some(11),
            nu8: Some(nu8.0),
            nu9: None,
            ..Default::default()
        })?
        .with_funding_streams(vec![ConfiguredFundingStreams {
            height_range: Some(nu8..Height(100)),
            recipients: Some(vec![
                ConfiguredFundingStreamRecipient::new_for(ZcashFoundation),
                ConfiguredFundingStreamRecipient {
                    receiver: Deferred,
                    numerator: 12,
                    addresses: None,
                },
            ]),
        }])
        .to_network()?;
    let params = MinerParams::from(
        MinerAddress::decode(
            &net,
            default_miner_address(net.kind(), &MinerAddressType::Unified),
        )
        .expect("hard-coded unified miner address is valid"),
    );

    let tx = TransactionTemplate::new_coinbase(
        &net,
        nu8,
        &params,
        Amount::try_from(10_000)?,
        None,
        None,
    )?
    .data()
    .as_ref()
    .zcash_deserialize_into::<Transaction>()?;
    let coinbase = tx
        .v7_coinbase()
        .expect("the NU8 coinbase is a v7 transaction");

    assert_eq!(
        tx.value_pool_deltas().map(|deltas| deltas.len()),
        Some(4),
        "transparent, coinbase, Ironwood and fee deltas"
    );
    assert!(!tx.outputs().is_empty());
    assert_eq!(coinbase.lockbox_deposits().len(), 1);
    assert_coinbase_resource_usage(&net, nu8, &params, &tx)?;

    let resources = TransactionTemplate::coinbase_resource_usage(&net, nu8, &params, None, None)?;
    assert_eq!(
        tx.zcash_serialized_size() + MAX_COINBASE_DATA_LEN - coinbase.coinbase_data().len(),
        resources.max_serialized_size,
    );
    Ok(())
}

/// A shielded reward and a named gateway go into one coinbase: the reward note
/// still opens with the all-zero outgoing viewing key that consensus requires,
/// and the commitment is the only transparent output.
///
/// Run with `--release` because it generates a shielded proof.
#[test]
#[ignore]
fn announcing_shielded_coinbase_names_the_gateway() -> anyhow::Result<()> {
    let net = shielded_coinbase_testnet();
    let height = NetworkUpgrade::Nu6_3
        .activation_height(&net)
        .expect("NU6.3 activation height is configured");
    let commitment = MinerMeshCommitment::new(GatewayId::from_bytes(GATEWAY_ID));
    let mut params = MinerParams::from(
        MinerAddress::decode(
            &net,
            default_miner_address(net.kind(), &MinerAddressType::Unified),
        )
        .expect("hard-coded unified miner address is valid"),
    );
    params.set_mesh_commitment(commitment);

    let tx = coinbase_transaction(&net, height, &params)?;

    assert_coinbase_resource_usage(&net, height, &params, &tx)?;
    assert!(tx.ironwood_shielded_data().is_some());
    assert!(decrypts_successfully(&tx, &net, height));
    assert_eq!(tx.outputs(), [commitment.to_output()]);
    Ok(())
}

fn shielded_coinbase_testnet() -> Network {
    testnet::Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            overwinter: Some(1),
            sapling: Some(2),
            blossom: Some(3),
            heartwood: Some(4),
            canopy: Some(5),
            nu5: Some(6),
            nu6: Some(7),
            nu6_1: Some(8),
            nu6_2: Some(9),
            nu6_3: Some(10),
            nu7: Some(11),
            nu8: Some(12),
            nu9: None,
            ..Default::default()
        })
        .expect("configured activation heights are valid")
        .clear_funding_streams()
        .to_network()
        .expect("configured network is valid")
}

fn coinbase_transaction(
    net: &Network,
    height: Height,
    miner_params: &MinerParams,
) -> anyhow::Result<Transaction> {
    Ok(
        TransactionTemplate::new_coinbase(net, height, miner_params, Amount::zero(), None, None)?
            .data()
            .as_ref()
            // Deserialization contains checks for elementary consensus rules,
            // which must pass.
            .zcash_deserialize_into::<Transaction>()?,
    )
}

fn assert_coinbase_resource_usage(
    net: &Network,
    height: Height,
    miner_params: &MinerParams,
    transaction: &Transaction,
) -> anyhow::Result<()> {
    use zcash_transparent::coinbase::MAX_COINBASE_SCRIPT_LEN;

    let resources =
        TransactionTemplate::coinbase_resource_usage(net, height, miner_params, None, None)?;
    if let Some(coinbase) = transaction.v7_coinbase() {
        // A v7 coinbase carries the miner data in its coinbase bundle, not in a coinbase
        // input. The reservation must hold for the longest coinbase data, so add the bytes
        // this coinbase leaves unused. Every length up to the maximum encodes its CompactSize
        // prefix in one byte.
        let unused_coinbase_data_bytes =
            zakura_chain::transaction::v7::MAX_COINBASE_DATA_LEN - coinbase.coinbase_data().len();
        assert!(
            transaction.zcash_serialized_size() + unused_coinbase_data_bytes
                <= resources.max_serialized_size,
            "a {} byte coinbase with {unused_coinbase_data_bytes} unused coinbase data bytes \
             exceeds the {} byte reservation",
            transaction.zcash_serialized_size(),
            resources.max_serialized_size,
        );
    } else {
        let coinbase_script_len = transaction.inputs()[0]
            .coinbase_script()
            .expect("generated coinbase input has a canonical script")
            .len();

        assert_eq!(
            resources.max_serialized_size,
            transaction.zcash_serialized_size() + MAX_COINBASE_SCRIPT_LEN - coinbase_script_len,
        );
    }
    assert_eq!(resources.sigops, transaction.sigops());
    assert_eq!(
        resources.shielded_action_counts,
        transaction.shielded_action_counts(),
    );

    Ok(())
}

/// A template's transactions reserve their room in the response once, and the reservation covers
/// the largest values that their fields can hold. It changes neither the response's JSON nor its
/// size limit.
#[test]
fn template_transactions_reserve_their_response_once() {
    use crate::server::jsonrpc::{Id, MethodResponse};

    #[derive(serde::Serialize)]
    struct Template(
        #[serde(serialize_with = "super::serialize_transactions")]
        Vec<TransactionTemplate<amount::NonNegative>>,
    );

    let tx = TransactionTemplate {
        data: vec![0xab; 10_000].into(),
        hash: zakura_chain::transaction::Hash([1; 32]),
        auth_digest: zakura_chain::transaction::AuthDigest([2; 32]),
        depends: vec![],
        fee: Amount::try_from(amount::MAX_MONEY).unwrap(),
        sigops: u32::MAX,
        required: false,
        parsed: Default::default(),
    };
    let template = Template(vec![tx; 100]);
    let plain = serde_json::to_string(&template).unwrap();
    let hinted = 100 * (2 * 10_000 + super::TRANSACTION_JSON_OVERHEAD);
    assert!(plain.len() <= hinted, "the hint covers the largest fields");

    let response = MethodResponse::response(Id::Number(1), &Ok(&template), usize::MAX);
    assert_eq!(
        response.as_str(),
        format!(r#"{{"jsonrpc":"2.0","id":1,"result":{plain}}}"#)
    );
    let size = response.as_bytes().len();
    let envelope = size - plain.len();
    assert!(
        response.into_bytes().capacity() <= envelope + hinted,
        "the response buffer grew after its reservation"
    );

    assert!(!MethodResponse::response(Id::Number(1), &Ok(&template), size).is_error());
    assert!(MethodResponse::response(Id::Number(1), &Ok(&template), size - 1).is_error());
}

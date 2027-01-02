//! Zebra supported RPC methods.
//!
//! Based on the [`zcashd` RPC methods](https://zcash.github.io/rpc/)
//! as used by `lightwalletd.`
//!
//! Some parts of the `zcashd` RPC documentation are outdated.
//! So this implementation follows the `zcashd` server and `lightwalletd` client implementations.
//!
//! # Developing this module
//!
//! If RPCs are added or changed, ensure the following:
//!
//! - Request types can be instantiated from dependent crates, and
//!   response types are fully-readable (up to each leaf component), meaning
//!   every field on response types can be read, and any types used in response
//!   types has an appropriate API for either directly accessing their fields, or
//!   has an appropriate API for accessing any relevant data.
//!
//!   This should be achieved, wherever possible, by:
//!   - Use [`getset::Getters`] and [`getset::CopyGetters`] with `new` to keep
//!     response accessors consistent. Select `#[getset(get = "pub")]` for
//!     borrowed fields and `#[getset(get_copy = "pub")]` for fields returned
//!     by value. Check the `serialization_tests` test crate for the expected
//!     return types.
//!   - If a field is added, use `#[new(...)]` so that it's not added to the
//!     constructor. If that is unavoidable, then it will require a major
//!     version bump.
//!
//! - A test has been added to the `serialization_tests` test crate to ensure the above.

use std::{
    cmp,
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
    ops::RangeInclusive,
    sync::Arc,
    time::Duration,
};
use zakura_node_services::block_memory::{is_read_capacity_refusal, TransactionHandle};

use async_trait::async_trait;
use chrono::Utc;
use derive_new::new;
use futures::{future::OptionFuture, stream::FuturesOrdered, StreamExt, TryFutureExt};
use getset::{CopyGetters, Getters};
use hex::{FromHex, ToHex};
use indexmap::IndexMap;
use serde::Deserialize;
use tokio::{
    sync::{broadcast, mpsc, watch},
    task::JoinHandle,
};
use tower::{Service, ServiceExt};
use tracing::Instrument;

use zakura_chain::{
    amount::{Amount, NegativeAllowed},
    block::{self, Block, Commitment, Header, Height, SerializedBlock, TryIntoHeight},
    chain_sync_status::ChainSyncStatus,
    chain_tip::{ChainTip, NetworkChainTipHeightEstimator},
    miner_mesh::MinerMeshCommitment,
    parameters::{
        subsidy::{
            block_subsidy, founders_reward, funding_stream_values, is_zip234_active, miner_subsidy,
            parent_nsm_value_balance,
        },
        ConsensusBranchId, Network, NetworkUpgrade, ShieldedPoolFreeze, ShieldedPoolFreezes,
        GENESIS_PREVIOUS_BLOCK_HASH,
    },
    serialization::{BytesInDisplayOrder, Duration32, ZcashDeserialize, ZcashSerialize},
    shielded_pool::ShieldedPool,
    subtree::NoteCommitmentSubtreeIndex,
    transaction::{self, SerializedTransaction, Transaction, UnminedTx},
    transparent::{self, Address, OutputIndex},
    value_balance::ValueBalance,
    work::{
        difficulty::{CompactDifficulty, ExpandedDifficulty, ParameterDifficulty, U256},
        equihash::Solution,
    },
};
use zakura_consensus::{
    funding_stream_address, router::service_trait::BlockVerifierService, RouterError,
};
use zakura_jsonl_trace::JsonlEventEmitter;
use zakura_network::{address_book_peers::AddressBookPeers, types::PeerServices, PeerSocketAddr};
use zakura_node_services::mempool::{self, CreatedOrSpent, MempoolService};
use zakura_node_services::task::spawn_erased;
use zakura_state::{
    AnyTx, HashOrHeight, OutputLocation, ReadRequest, ReadResponse, ReadState as ReadStateService,
    State as StateService,
};
use zcash_address::{unified::Encoding, TryFromAddress};
use zcash_protocol::consensus::{self, Parameters};

use crate::{
    client::TransactionTemplate,
    client::Treestate,
    config,
    methods::types::{
        validate_address::validate_address, z_validate_address::z_validate_address, zec::Zec,
    },
    queue::Queue,
    server::{
        self,
        error::{MapError, OkOrError},
        jsonrpc::{ErrorCode, ErrorObject, RpcResult as Result},
    },
};

pub(crate) mod hex_data;
pub(crate) mod trees;
pub(crate) mod types;

use hex_data::HexData;
use trees::{
    GetRecoveryTreestateResponse, GetSubtreesByIndexResponse, GetTreestateResponse, SubtreeRpcData,
};
use types::get_block_template::prepared_candidates::ResolvePreparedCandidateError;

use types::{
    chain_tips::{self, GetChainTipsResponse},
    get_block_template::{
        constants::{
            DEFAULT_SOLUTION_RATE_WINDOW_SIZE, MAX_TEMPLATE_REBUILDS, MEMPOOL_LONG_POLL_INTERVAL,
            ZCASHD_FUNDING_STREAM_ORDER,
        },
        proposal::proposal_block_from_template,
        synced_to_tip,
        trace::{next_request_id, BuildTimes, MiningTemplateTrace, WaitReason},
        BlockTemplateResponse, BlockTemplateTimeSource, GetBlockTemplateHandler,
        GetBlockTemplateParameters, GetBlockTemplateResponse, QueuedTemplate, TemplateBuildWork,
    },
    get_blockchain_info::GetBlockchainInfoBalance,
    get_mempool_info::GetMempoolInfoResponse,
    get_mining_info::GetMiningInfoResponse,
    get_raw_mempool::{self, GetRawMempoolResponse},
    get_standard_fee::GetStandardFeeResponse,
    long_poll::LongPollInput,
    miner_mesh_info::{GetMinerMeshInfoResponse, MeshNode, MinerMeshSources},
    network_info::{GetNetworkInfoResponse, NetworkInfo},
    peer_info::PeerInfo,
    submit_block::{
        EarlyMinedBlock, MinedBlockSubmission, PendingBlockRegistry, SubmitBlockErrorResponse,
        SubmitBlockParameters, SubmitBlockResponse, SubmitSolutionErrorResponse,
        SubmitSolutionParameters, SubmitSolutionResponse,
    },
    subsidy::GetBlockSubsidyResponse,
    transaction::TransactionObject,
    unified_address::ZListUnifiedReceiversResponse,
    validate_address::ValidateAddressResponse,
    z_validate_address::ZValidateAddressResponse,
};
use unspendable_input::{check_inputs, Inputs, SPENT_LOOKUP_TIMEOUT};

/// Calls a Tower service and maps readiness or call errors to
/// [`server::error::LegacyCode::Misc`].
async fn call_service<S, Request>(service: S, request: Request) -> Result<S::Response>
where
    S: Service<Request>,
    S::Error: ToString,
{
    service.oneshot(request).await.map_misc_error()
}

/// Wake once the remaining space cannot fit another average transaction.
/// Selection still checks each transaction against the actual block limits.
fn pool_fills_template(limit: usize, bytes: usize, count: usize) -> bool {
    count != 0 && (bytes >= limit || limit - bytes < bytes / count)
}

#[test]
fn compact_refresh_waits_for_a_full_transaction_budget() {
    assert!(!pool_fills_template(1000, 0, 0));
    assert!(!pool_fills_template(1000, 750, 3));
    assert!(pool_fills_template(1000, 900, 3));
    assert!(pool_fills_template(1000, 1000, 4));
    assert!(pool_fills_template(1000, 1250, 5));
}

/// Poll only summary bytes until the compact template fills. A stalled stats
/// request must not extend the regular refresh deadline.
async fn wait_for_template_refresh<M>(mempool: M, watch_limit: Option<usize>)
where
    M: Service<mempool::Request, Response = mempool::Response> + Clone,
    M::Error: ToString,
{
    let interval = Duration::from_secs(MEMPOOL_LONG_POLL_INTERVAL);
    let Some(limit) = watch_limit else {
        tokio::time::sleep(interval).await;
        return;
    };
    let filled = async {
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if let Ok(mempool::Response::QueueStats { size, bytes, .. }) =
                call_service(mempool.clone(), mempool::Request::QueueStats).await
            {
                if pool_fills_template(limit, bytes, size) {
                    break;
                }
            }
        }
    };
    let _ = tokio::time::timeout(interval, filled).await;
}

#[tokio::test(start_paused = true)]
async fn compact_refresh_wakes_on_fill_and_bounds_stalled_stats() {
    let full = tower::service_fn(|request| async move {
        assert!(matches!(request, mempool::Request::QueueStats));
        Ok::<_, std::convert::Infallible>(mempool::Response::QueueStats {
            size: 3,
            bytes: 900,
            usage: 900,
            fully_notified: None,
        })
    });
    let start = tokio::time::Instant::now();
    wait_for_template_refresh(full, Some(1000)).await;
    assert!(start.elapsed() < Duration::from_secs(MEMPOOL_LONG_POLL_INTERVAL));
    let start = tokio::time::Instant::now();
    wait_for_template_refresh(full, None).await;
    assert_eq!(
        start.elapsed(),
        Duration::from_secs(MEMPOOL_LONG_POLL_INTERVAL)
    );
    let stalled = tower::service_fn(|_| {
        std::future::pending::<std::result::Result<mempool::Response, std::convert::Infallible>>()
    });
    let start = tokio::time::Instant::now();
    wait_for_template_refresh(stalled, Some(1000)).await;
    assert_eq!(
        start.elapsed(),
        Duration::from_secs(MEMPOOL_LONG_POLL_INTERVAL)
    );
}

/// The attempts [`call_at_one_tip`] makes before it gives up.
const ONE_TIP_ATTEMPTS: usize = 4;

/// Answers `requests` in order, from one best chain.
///
/// An address RPC reads its transparent addresses and its PQ addresses with separate requests.
/// A block committed between them could count a coin that moves from one kind to the other
/// twice, or not at all. So this reads the best chain tip before and after the requests, and
/// retries if it changed. A single request needs no check.
///
/// # Errors
///
/// Returns the first state error, or a [`server::error::LegacyCode::Misc`] error if the best
/// chain changes during every attempt.
async fn call_at_one_tip<ReadState>(
    read_state: &ReadState,
    requests: Vec<ReadRequest>,
) -> Result<Vec<ReadResponse>>
where
    ReadState: ReadStateService,
{
    if requests.len() == 1 {
        let request = requests.into_iter().next().expect("the length is 1");
        return Ok(vec![call_service(read_state.clone(), request).await?]);
    }

    let tip = || async {
        match call_service(read_state.clone(), ReadRequest::Tip).await? {
            ReadResponse::Tip(tip) => Ok::<_, ErrorObject>(tip),
            response => unreachable!("unmatched response to a Tip request: {response:?}"),
        }
    };

    for _ in 0..ONE_TIP_ATTEMPTS {
        let tip_before = tip().await?;

        let mut responses = Vec::with_capacity(requests.len());
        for request in &requests {
            responses.push(call_service(read_state.clone(), request.clone()).await?);
        }

        if tip().await? == tip_before {
            return Ok(responses);
        }
    }

    Err(ErrorObject::new(
        server::error::LegacyCode::Misc,
        "the chain tip changed during every attempt to read it; retry",
    ))
}

mod openrpc;

include!("methods/rpc_openrpc.rs");

/// The access class assigned to an RPC method.
///
/// Every registered method must have exactly one class. This makes additions
/// fail closed until their intended exposure is reviewed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RpcAccess {
    /// Available on restricted unauthenticated Mainnet and Testnet RPC listeners.
    Unauthenticated,

    /// Available on authenticated listeners, on Regtest, or by explicit opt-in.
    Admin,

    /// A Regtest control method retained on the full RPC surface.
    Test,
}

/// The method set exposed by one RPC listener.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RpcSurface {
    /// The explicitly classified unauthenticated compatibility method set.
    Restricted,

    /// Compatibility and administrative methods, excluding test controls.
    WithAdmin,

    /// Every registered method.
    Full,
}

impl RpcSurface {
    /// Returns whether this surface exposes `method_name`.
    pub(crate) fn exposes(self, method_name: &str) -> bool {
        match self {
            Self::Restricted => rpc_method_access(method_name) == Some(RpcAccess::Unauthenticated),
            Self::WithAdmin => matches!(
                rpc_method_access(method_name),
                Some(RpcAccess::Unauthenticated | RpcAccess::Admin)
            ),
            Self::Full => true,
        }
    }
}

/// The reviewed access class for every registered JSON-RPC method.
///
/// The unauthenticated set intentionally preserves existing access for normal
/// query, transaction submission, mining, lightwalletd, and fleet health use.
/// Operators that want credentials on every method can enable cookie
/// authentication. This classification does not mean that these methods are
/// hardened for arbitrary Internet traffic.
///
/// Keep this list synchronized with the generated [`RpcServer`] trait. Server
/// startup and unit tests reject methods that are missing from either side.
pub(crate) const RPC_METHOD_ACCESS: &[(&str, RpcAccess)] = &[
    ("getinfo", RpcAccess::Unauthenticated),
    ("getdeprecationinfo", RpcAccess::Unauthenticated),
    ("getblockchaininfo", RpcAccess::Unauthenticated),
    ("getaddressbalance", RpcAccess::Unauthenticated),
    ("sendrawtransaction", RpcAccess::Unauthenticated),
    ("getblock", RpcAccess::Unauthenticated),
    ("getblockheader", RpcAccess::Unauthenticated),
    ("getbestblockhash", RpcAccess::Unauthenticated),
    ("getbestblockheightandhash", RpcAccess::Unauthenticated),
    ("getchaintips", RpcAccess::Unauthenticated),
    ("getmempoolinfo", RpcAccess::Unauthenticated),
    ("getrawmempool", RpcAccess::Unauthenticated),
    ("z_gettreestate", RpcAccess::Unauthenticated),
    ("z_getrecoverytreestate", RpcAccess::Unauthenticated),
    ("z_getsubtreesbyindex", RpcAccess::Unauthenticated),
    ("getrawtransaction", RpcAccess::Unauthenticated),
    ("getaddresstxids", RpcAccess::Unauthenticated),
    ("getaddressutxos", RpcAccess::Unauthenticated),
    ("stop", RpcAccess::Test),
    ("getblockcount", RpcAccess::Unauthenticated),
    ("getblockhash", RpcAccess::Unauthenticated),
    ("getblocktemplate", RpcAccess::Unauthenticated),
    ("submitblock", RpcAccess::Unauthenticated),
    ("submitsolution", RpcAccess::Unauthenticated),
    ("getmininginfo", RpcAccess::Unauthenticated),
    ("getnetworksolps", RpcAccess::Unauthenticated),
    ("getnetworkhashps", RpcAccess::Unauthenticated),
    ("getnetworkinfo", RpcAccess::Unauthenticated),
    ("getpeerinfo", RpcAccess::Unauthenticated),
    ("ping", RpcAccess::Unauthenticated),
    ("validateaddress", RpcAccess::Unauthenticated),
    ("z_validateaddress", RpcAccess::Unauthenticated),
    ("getstandardfee", RpcAccess::Unauthenticated),
    ("getblocksubsidy", RpcAccess::Unauthenticated),
    ("getdifficulty", RpcAccess::Unauthenticated),
    ("z_listunifiedreceivers", RpcAccess::Unauthenticated),
    ("invalidateblock", RpcAccess::Admin),
    ("reconsiderblock", RpcAccess::Admin),
    ("preciousblock", RpcAccess::Admin),
    ("getminermeshinfo", RpcAccess::Admin),
    ("generate", RpcAccess::Test),
    ("addnode", RpcAccess::Test),
    ("rpc.discover", RpcAccess::Unauthenticated),
    ("gettxout", RpcAccess::Unauthenticated),
];

/// Returns the reviewed access class for `method_name`.
pub(crate) fn rpc_method_access(method_name: &str) -> Option<RpcAccess> {
    RPC_METHOD_ACCESS
        .iter()
        .find_map(|(name, access)| (*name == method_name).then_some(*access))
}

// TODO: Review the parameter descriptions below, and update them as needed:
// https://github.com/ZcashFoundation/zebra/issues/10320
pub(super) const PARAM_VERBOSE_DESC: &str =
    "Boolean flag to indicate verbosity, true for a json object, false for hex encoded data.";
pub(super) const PARAM_POOL_DESC: &str = "The pool from which subtrees should be returned. \
Either \"sapling\", \"orchard\", or \"ironwood\".";
pub(super) const PARAM_START_INDEX_DESC: &str =
    "The index of the first 2^16-leaf subtree to return.";
pub(super) const PARAM_LIMIT_DESC: &str = "The maximum number of subtrees to return.";
pub(super) const PARAM_REQUEST_DESC: &str = "The request object containing the parameters.";
pub(super) const PARAM_INDEX_DESC: &str = "The index of the subtree to return.";
pub(super) const PARAM_RAW_TRANSACTION_HEX_DESC: &str = "The hex-encoded raw transaction bytes.";
#[allow(non_upper_case_globals)]
pub(super) const PARAM__ALLOW_HIGH_FEES_DESC: &str = "Whether to allow high fees.";
pub(super) const PARAM_NUM_BLOCKS_DESC: &str = "The number of blocks to return.";
pub(super) const PARAM_HEIGHT_DESC: &str = "The height of the block to return.";
pub(super) const PARAM_COMMAND_DESC: &str = "The command to execute.";
#[allow(non_upper_case_globals)]
pub(super) const PARAM__PARAMETERS_DESC: &str = "The parameters for the command.";
pub(super) const PARAM_BLOCK_HASH_DESC: &str = "The hash of the block to return.";
pub(super) const PARAM_ADDRESS_DESC: &str = "The address to return.";
pub(super) const PARAM_ADDRESS_STRINGS_DESC: &str = "The addresses to return.";
pub(super) const PARAM_ADDR_DESC: &str = "The address to return.";
pub(super) const PARAM_HEX_DATA_DESC: &str = "The hex-encoded data to return.";
pub(super) const PARAM_TXID_DESC: &str = "The transaction ID to return.";
pub(super) const PARAM_HASH_OR_HEIGHT_DESC: &str = "The block hash or height to return.";
pub(super) const PARAM_PARAMETERS_DESC: &str = "The parameters for the command.";
pub(super) const PARAM_VERBOSITY_DESC: &str = "Whether to include verbose output.";
pub(super) const PARAM_N_DESC: &str = "The output index in the transaction.";
pub(super) const PARAM_INCLUDE_MEMPOOL_DESC: &str =
    "Whether to include mempool transactions in the response.";
pub(super) const RESULT_GETMINERMESHINFO_DESC: &str =
    "The node's miner mesh window, ranked gateways, connection slots, and registered peers.";
pub(super) const RESULT_PRECIOUSBLOCK_DESC: &str =
    "Always null. Errors are returned as JSON-RPC errors.";

mod hex_serde;

#[cfg(unix)]
mod unix;

#[cfg(test)]
mod tests;

server::jsonrpc::rpc_trait! {
/// RPC method signatures.
pub trait RpcServer {
    /// Returns software information from the RPC server, as a
    /// [`GetInfoResponse`] JSON struct.
    ///
    /// zcashd reference: [`getinfo`](https://zcash.github.io/rpc/getinfo.html)
    /// method: post
    /// tags: control
    ///
    /// # Notes
    ///
    /// [The zcashd reference](https://zcash.github.io/rpc/getinfo.html) might not show some fields
    /// in Zebra's [`GetInfoResponse`]. Zebra uses the field names and formats
    /// from the [zcashd
    /// code](https://github.com/zcash/zcash/blob/v4.6.0-1/src/rpc/misc.cpp#L86-L87).
    ///
    /// Some fields from the zcashd reference are missing from Zebra's
    /// [`GetInfoResponse`]. It only contains the fields
    /// [required for lightwalletd support.](https://github.com/zcash/lightwalletd/blob/v0.4.9/common/common.go#L91-L95)
    #[method(name = "getinfo")]
    async fn get_info(&self) -> Result<GetInfoResponse>;

    /// Returns end-of-support information for this node release, as a
    /// [`GetDeprecationInfoResponse`] JSON struct.
    ///
    /// zcashd reference:
    /// [`getdeprecationinfo`](https://zcash.github.io/rpc/getdeprecationinfo.html)
    /// method: post
    /// tags: network
    ///
    /// # Notes
    ///
    /// As in zcashd, the `end_of_service` object is only present on Mainnet,
    /// where end of support is enforced. Zakura reports the estimated last
    /// height this release supports in `end_of_service.block_height`; the node
    /// halts when the tip goes past it.
    ///
    /// Some fields from the zcashd response are missing from Zakura's response:
    /// `version` and `subversion` are available from `getinfo`,
    /// `deprecationheight` is deprecated in zcashd, and Zakura does not have
    /// zcashd's feature deprecation framework.
    ///
    /// The estimate assumes the node is synced to the network tip; during
    /// initial sync it is significantly overestimated.
    #[method(name = "getdeprecationinfo")]
    async fn get_deprecation_info(&self) -> Result<GetDeprecationInfoResponse>;

    /// Returns blockchain state information, as a [`GetBlockchainInfoResponse`] JSON struct.
    ///
    /// zcashd reference: [`getblockchaininfo`](https://zcash.github.io/rpc/getblockchaininfo.html)
    /// method: post
    /// tags: blockchain
    ///
    /// # Notes
    ///
    /// Some fields from the zcashd reference are missing from Zebra's [`GetBlockchainInfoResponse`]. It only contains the fields
    /// [required for lightwalletd support.](https://github.com/zcash/lightwalletd/blob/v0.4.9/common/common.go#L72-L89)
    ///
    /// Zebra includes `ironwood` and `fdldf` value pool entries. Like other value
    /// pool entries, they can be present with a zero balance.
    #[method(name = "getblockchaininfo")]
    async fn get_blockchain_info(&self) -> Result<GetBlockchainInfoResponse>;

    /// Returns the total balance of provided `addresses` in a
    /// [`GetAddressBalanceResponse`] instance.
    ///
    /// zcashd reference: [`getaddressbalance`](https://zcash.github.io/rpc/getaddressbalance.html)
    /// method: post
    /// tags: address
    ///
    /// # Parameters
    ///
    /// - `address_strings`: (object, example={"addresses": ["tmYXBYJj1K7vhejSec5osXK2QsGa5MTisUQ"]}) A JSON map with a single entry
    ///     - `addresses`: (array of strings) A list of base-58 encoded transparent addresses or PQ addresses.
    ///
    /// # Notes
    ///
    /// This RPC also accepts post-quantum (PQ) addresses in `addresses`.
    /// The balance and the received total then include the mined PQ coins locked to them.
    /// `zakura_chain::transparent::PqAddress` defines the PQ address encoding.
    ///
    /// zcashd also accepts a single string parameter instead of an array of strings, but Zebra
    /// doesn't because lightwalletd always calls this RPC with an array of addresses.
    ///
    /// zcashd also returns the total amount of Zatoshis received by the addresses, but Zebra
    /// doesn't because lightwalletd doesn't use that information.
    ///
    /// The RPC documentation says that the returned object has a string `balance` field, but
    /// zcashd actually [returns an
    /// integer](https://github.com/zcash/lightwalletd/blob/bdaac63f3ee0dbef62bde04f6817a9f90d483b00/common/common.go#L128-L130).
    #[method(name = "getaddressbalance")]
    async fn get_address_balance(
        &self,
        address_strings: GetAddressBalanceRequest,
    ) -> Result<GetAddressBalanceResponse>;

    /// Sends the raw bytes of a signed transaction to the local node's mempool, if the transaction is valid.
    /// Returns the [`SendRawTransactionResponse`] for the transaction, as a
    /// JSON string.
    ///
    /// zcashd reference: [`sendrawtransaction`](https://zcash.github.io/rpc/sendrawtransaction.html)
    /// method: post
    /// tags: transaction
    ///
    /// # Parameters
    ///
    /// - `raw_transaction_hex`: (string, required, example="signedhex") The hex-encoded raw transaction bytes.
    /// - `allow_high_fees`: (bool, optional) A legacy parameter accepted by zcashd but ignored by Zebra.
    ///
    /// # Notes
    ///
    /// zcashd accepts an optional `allowhighfees` parameter. Zebra doesn't support this parameter,
    /// because lightwalletd doesn't use it.
    #[method(name = "sendrawtransaction")]
    async fn send_raw_transaction(
        &self,
        raw_transaction_hex: String,
        _allow_high_fees: Option<bool>,
    ) -> Result<SendRawTransactionResponse>;

    /// Returns the requested block by hash or height, as a
    /// [`GetBlockResponse`] JSON string.
    /// If the block is not in Zebra's state, returns
    /// [error code `-8`.](https://github.com/zcash/zcash/issues/5758) if a height was
    /// passed or -5 if a hash was passed.
    ///
    /// zcashd reference: [`getblock`](https://zcash.github.io/rpc/getblock.html)
    /// method: post
    /// tags: blockchain
    ///
    /// # Parameters
    ///
    /// - `hash_or_height`: (string, required, example="1") The hash or height for the block to be returned.
    /// - `verbosity`: (number, optional, default=1, example=1) 0 for hex encoded data, 1 for a json object, and 2 for json object with transaction data.
    ///
    /// # Notes
    ///
    /// The `size` field is only returned with verbosity=2.
    ///
    /// The undocumented `chainwork` field is not returned.
    ///
    /// With verbosity=2, transaction objects include `ironwood` only when the
    /// transaction contains Ironwood shielded data. Block `trees` can include an
    /// Ironwood tree entry when the state has one for the requested block.
    ///
    /// With verbosity=2, v7 transaction objects include `pqvin` and `pqvout`
    /// only when the transaction has post-quantum inputs or outputs. Each
    /// `pqvout[].n` continues the output numbering after the legacy outputs.
    #[method(name = "getblock")]
    async fn get_block(
        &self,
        hash_or_height: String,
        verbosity: Option<u8>,
    ) -> Result<GetBlockResponse>;

    /// Returns the requested block header by hash or height, as a
    /// [`GetBlockHeaderResponse`] JSON string.
    /// If the block is not in Zebra's state,
    /// returns [error code `-8`.](https://github.com/zcash/zcash/issues/5758)
    /// if a height was passed or -5 if a hash was passed.
    ///
    /// zcashd reference: [`getblockheader`](https://zcash.github.io/rpc/getblockheader.html)
    /// method: post
    /// tags: blockchain
    ///
    /// # Parameters
    ///
    /// - `hash_or_height`: (string, required, example="1") The hash or height for the block to be returned.
    /// - `verbose`: (bool, optional, default=false, example=true) false for hex encoded data, true for a json object
    ///
    /// # Notes
    ///
    /// The undocumented `chainwork` field is not returned.
    #[method(name = "getblockheader")]
    async fn get_block_header(
        &self,
        hash_or_height: String,
        verbose: Option<bool>,
    ) -> Result<GetBlockHeaderResponse>;

    /// Returns the hash of the current best blockchain tip block, as a
    /// [`GetBlockHashResponse`] JSON string.
    ///
    /// zcashd reference: [`getbestblockhash`](https://zcash.github.io/rpc/getbestblockhash.html)
    /// method: post
    /// tags: blockchain
    #[method(name = "getbestblockhash")]
    fn get_best_block_hash(&self) -> Result<GetBlockHashResponse>;

    /// Returns the height and hash of the current best blockchain tip block, as a [`GetBlockHeightAndHashResponse`] JSON struct.
    ///
    /// zcashd reference: none
    /// method: post
    /// tags: blockchain
    #[method(name = "getbestblockheightandhash")]
    fn get_best_block_height_and_hash(&self) -> Result<GetBlockHeightAndHashResponse>;

    /// Returns information about every tip in the block tree that this node still
    /// tracks, including the best chain and orphaned branches.
    ///
    /// zcashd reference: [`getchaintips`](https://zcash.github.io/rpc/getchaintips.html)
    /// method: post
    /// tags: blockchain
    ///
    /// # Notes
    ///
    /// zcashd answers this call by scanning its entire block index under `cs_main`,
    /// which costs seconds once the index holds millions of entries and blocks every
    /// other RPC for that whole time. Zakura reads only the chains it holds in
    /// memory, so the cost is bounded by the number of tracked forks rather than by
    /// the height of the chain.
    ///
    /// The two nodes therefore report different tips. zcashd's block index is never
    /// pruned, so it lists every stale tip it has ever seen. Zakura drops a fork once
    /// it falls below the finalized tip, so it lists the tips that are still live:
    /// the best chain, the non-finalized forks, recently invalidated branches, and
    /// the selected header chain when some block bodies are unavailable.
    ///
    /// Zakura never returns zcashd's `valid-headers` or `unknown` statuses. Every
    /// block in its non-finalized state is contextually verified, so a tip is either
    /// fully valid, invalidated, or known only by its header.
    ///
    /// `branchlen` can be short for an `invalid` tip. Zakura tracks a limited number
    /// of forks, and it can drop the chain that an invalidated branch forked from.
    /// The branch is still reported, but its length is then measured from the deepest
    /// block the node still tracks.
    #[method(name = "getchaintips")]
    async fn get_chain_tips(&self) -> Result<GetChainTipsResponse>;

    /// Returns details on the active state of the TX memory pool.
    ///
    /// zcash reference: [`getmempoolinfo`](https://zcash.github.io/rpc/getmempoolinfo.html)
    #[method(name = "getmempoolinfo")]
    async fn get_mempool_info(&self) -> Result<GetMempoolInfoResponse>;

    /// Returns all transaction ids in the memory pool, as a JSON array.
    ///
    /// # Parameters
    ///
    /// - `verbose`: (boolean, optional, default=false) true for a json object, false for array of transaction ids.
    ///
    /// zcashd reference: [`getrawmempool`](https://zcash.github.io/rpc/getrawmempool.html)
    /// method: post
    /// tags: blockchain
    #[method(name = "getrawmempool")]
    async fn get_raw_mempool(&self, verbose: Option<bool>) -> Result<GetRawMempoolResponse>;

    /// Returns information about the given block's Sapling, Orchard, and when
    /// available Ironwood tree state.
    ///
    /// zcashd reference: [`z_gettreestate`](https://zcash.github.io/rpc/z_gettreestate.html)
    /// method: post
    /// tags: blockchain
    ///
    /// # Parameters
    ///
    /// - `hash | height`: (string, required, example="00000000febc373a1da2bd9f887b105ad79ddc26ac26c2b28652d64e5207c5b5") The block hash or height.
    ///
    /// # Notes
    ///
    /// The zcashd doc reference above says that the parameter "`height` can be
    /// negative where -1 is the last known valid block". On the other hand,
    /// `lightwalletd` only uses positive heights, so Zebra does not support
    /// negative heights.
    ///
    /// The `ironwood` field contains empty commitments unless Ironwood tree
    /// state is available for the requested block.
    #[method(name = "z_gettreestate")]
    async fn z_get_treestate(&self, hash_or_height: String) -> Result<GetTreestateResponse>;

    /// Returns the post-quantum recovery trees at the end of the given block.
    ///
    /// zcashd reference: none
    /// method: post
    /// tags: blockchain
    ///
    /// # Parameters
    ///
    /// - `hash | height`: (string, required, example="3428143") The block hash or height.
    ///
    /// # Notes
    ///
    /// The response omits a pool if the node has no recovery data for it at this block.
    ///
    /// - Ironwood: the tree at the end of this block. It needs `state.recovery_trees`, and a node
    ///   that starts from a hardcoded tree has none for older blocks.
    /// - Orchard: the final tree, from the end of the block before recovery activates on. A reorg that
    ///   replaces that block can change it. It also needs `state.recovery_trees`.
    /// - Sapling: the root and size without a frontier, from the last block of the tree on.
    ///   A pinned root is available only after the node verifies it against the finalized chain.
    ///   Without a pin, the node replays archived blocks. A reorg that replaces the last block
    ///   of the tree can change this root. Query it again after such a reorg.
    ///
    /// `root` is in the byte order of the hash, while `z_gettreestate` reverses the Sapling root. It
    /// is left out if the tree has no notes. `size` is the number of notes. `frontier` is what a
    /// wallet needs to append later notes. It is not in the format of `z_gettreestate`, but in the
    /// one of `docs/design/pq-recovery-trees.md`, section 5.1.
    #[method(name = "z_getrecoverytreestate")]
    async fn z_get_recovery_treestate(
        &self,
        hash_or_height: String,
    ) -> Result<GetRecoveryTreestateResponse>;

    /// Returns information about a range of shielded subtrees.
    ///
    /// zcashd reference: [`z_getsubtreesbyindex`](https://zcash.github.io/rpc/z_getsubtreesbyindex.html) - TODO: fix link
    /// method: post
    /// tags: blockchain
    ///
    /// # Parameters
    ///
    /// - `pool`: (string, required) The pool from which subtrees should be returned.
    ///   Either "sapling", "orchard", or "ironwood".
    /// - `start_index`: (number, required) The index of the first 2^16-leaf subtree to return.
    /// - `limit`: (number, optional) The maximum number of subtree values to return.
    ///
    /// # Notes
    ///
    /// While Zebra is doing its initial subtree index rebuild, subtrees will become available
    /// starting at the chain tip. This RPC will return an empty list if the `start_index` subtree
    /// exists, but has not been rebuilt yet. This matches `zcashd`'s behaviour when subtrees aren't
    /// available yet. (But `zcashd` does its rebuild before syncing any blocks.)
    #[method(name = "z_getsubtreesbyindex")]
    async fn z_get_subtrees_by_index(
        &self,
        pool: String,
        start_index: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<GetSubtreesByIndexResponse>;

    /// Returns the raw transaction data, as a [`GetRawTransactionResponse`]
    /// JSON string or structure.
    ///
    /// zcashd reference: [`getrawtransaction`](https://zcash.github.io/rpc/getrawtransaction.html)
    /// method: post
    /// tags: transaction
    ///
    /// # Parameters
    ///
    /// - `txid`: (string, required, example="mytxid") The transaction ID of the transaction to be returned.
    /// - `verbose`: (number, optional, default=0, example=1) If 0, return a string of hex-encoded data, otherwise return a JSON object.
    /// - `blockhash` (string, optional) The block in which to look for the transaction
    ///
    /// # Notes
    ///
    /// Verbose transaction output includes `ironwood` only when the transaction
    /// contains Ironwood shielded data.
    ///
    /// Verbose v7 transaction output includes `pqvin` and `pqvout` only when the
    /// transaction has post-quantum inputs or outputs. Each `pqvout[].n`
    /// continues the output numbering after the legacy outputs.
    #[method(name = "getrawtransaction")]
    async fn get_raw_transaction(
        &self,
        txid: String,
        verbose: Option<u8>,
        block_hash: Option<String>,
    ) -> Result<GetRawTransactionResponse>;

    /// Returns the transaction ids made by the provided transparent addresses or PQ addresses.
    ///
    /// zcashd reference: [`getaddresstxids`](https://zcash.github.io/rpc/getaddresstxids.html)
    /// method: post
    /// tags: address
    ///
    /// # Parameters
    ///
    /// - `request`: (required) Either:
    ///     - A single address string (e.g., `"tmYXBYJj1K7vhejSec5osXK2QsGa5MTisUQ"`), or
    ///     - An object with the following named fields:
    ///         - `addresses`: (array of strings, required) The addresses to get transactions from.
    ///         - `start`: (numeric, optional) The lower height to start looking for transactions (inclusive).
    ///         - `end`: (numeric, optional) The upper height to stop looking for transactions (inclusive).
    ///
    /// Example of the object form:
    /// ```json
    /// {
    ///   "addresses": ["tmYXBYJj1K7vhejSec5osXK2QsGa5MTisUQ"],
    ///   "start": 1000,
    ///   "end": 2000
    /// }
    /// ```
    ///
    /// # Notes
    ///
    /// - Only the multi-argument format is used by lightwalletd and this is what we currently support:
    /// <https://github.com/zcash/lightwalletd/blob/631bb16404e3d8b045e74a7c5489db626790b2f6/common/common.go#L97-L102>
    /// - It is recommended that users call the method with start/end heights such that the response can't be too large.
    /// - This RPC also accepts post-quantum (PQ) addresses. The reply
    ///   then also lists the mined transactions that send to or spend from the PQ coins locked
    ///   to them, once each, in chain order.
    #[method(name = "getaddresstxids")]
    async fn get_address_tx_ids(&self, request: GetAddressTxIdsRequest) -> Result<Vec<String>>;

    /// Returns all unspent outputs for a list of addresses.
    ///
    /// zcashd reference: [`getaddressutxos`](https://zcash.github.io/rpc/getaddressutxos.html)
    /// method: post
    /// tags: address
    ///
    /// # Parameters
    ///
    /// - `request`: (required) Either:
    ///     - A single address string (e.g., `"tmYXBYJj1K7vhejSec5osXK2QsGa5MTisUQ"`), or
    ///     - An object with the following named fields:
    ///         - `addresses`: (array, required, example=[\"tmYXBYJj1K7vhejSec5osXK2QsGa5MTisUQ\"]) The addresses to get outputs from.
    ///         - `chaininfo`: (boolean, optional, default=false) Include chain info with results
    ///
    /// # Notes
    ///
    /// lightwalletd always uses the multi-address request, without chaininfo:
    /// <https://github.com/zcash/lightwalletd/blob/master/frontend/service.go#L402>
    ///
    /// This RPC also accepts post-quantum (PQ) addresses. The reply then
    /// also lists the mined, unspent PQ coins locked to them, in chain order with the other
    /// outputs. A PQ coin's `address` is its PQ address, and its `script` is empty, because a
    /// PQ coin has no script. PQ output `j` of a transaction with `n` legacy transparent
    /// outputs has `outputIndex` `n + j`.
    #[method(name = "getaddressutxos")]
    async fn get_address_utxos(
        &self,
        request: GetAddressUtxosRequest,
    ) -> Result<GetAddressUtxosResponse>;

    /// Stop the running zakurad process.
    ///
    /// # Notes
    ///
    /// - Works for non windows targets only.
    /// - Works only if the network of the running zakurad process is `Regtest`.
    ///
    /// zcashd reference: [`stop`](https://zcash.github.io/rpc/stop.html)
    /// method: post
    /// tags: control
    #[method(name = "stop")]
    fn stop(&self) -> Result<String>;

    /// Returns the height of the most recent block in the best valid block chain (equivalently,
    /// the number of blocks in this chain excluding the genesis block).
    ///
    /// zcashd reference: [`getblockcount`](https://zcash.github.io/rpc/getblockcount.html)
    /// method: post
    /// tags: blockchain
    #[method(name = "getblockcount")]
    fn get_block_count(&self) -> Result<u32>;

    /// Returns the hash of the block of a given height iff the index argument correspond
    /// to a block in the best chain.
    ///
    /// zcashd reference: [`getblockhash`](https://zcash-rpc.github.io/getblockhash.html)
    /// method: post
    /// tags: blockchain
    ///
    /// # Parameters
    ///
    /// - `index`: (numeric, required, example=1) The block index.
    ///
    /// # Notes
    ///
    /// - If `index` is positive then index = block height.
    /// - If `index` is negative then -1 is the last known valid block.
    #[method(name = "getblockhash")]
    async fn get_block_hash(&self, index: i32) -> Result<GetBlockHashResponse>;

    /// Returns a block template for mining new Zcash blocks.
    ///
    /// # Parameters
    ///
    /// - `jsonrequestobject`: (string, optional) A JSON object containing arguments.
    ///
    /// zcashd reference: [`getblocktemplate`](https://zcash-rpc.github.io/getblocktemplate.html)
    /// method: post
    /// tags: mining
    ///
    /// # Notes
    ///
    /// Server lists are not supported. Long polling, block proposals, and work IDs are supported.
    ///
    /// Miners can make arbitrary changes to blocks, as long as:
    /// - the data sent to `submitblock` is a valid Zcash block, and
    /// - the parent block is a valid block that Zebra already has, or will receive soon.
    ///
    /// Zebra verifies blocks in parallel, and keeps recent chains in parallel,
    /// so moving between chains and forking chains is very cheap.
    #[method(name = "getblocktemplate")]
    #[encode_on_blocking_thread_if(GetBlockTemplateResponse::has_transactions)]
    async fn get_block_template(
        &self,
        parameters: Option<GetBlockTemplateParameters>,
    ) -> Result<GetBlockTemplateResponse>;

    /// Submits block to the node to be validated and committed.
    /// Returns the [`SubmitBlockResponse`] for the operation, as a JSON string.
    ///
    /// zcashd reference: [`submitblock`](https://zcash.github.io/rpc/submitblock.html)
    /// method: post
    /// tags: mining
    ///
    /// # Parameters
    ///
    /// - `hexdata`: (string, required)
    /// - `jsonparametersobject`: (string, optional)
    ///
    /// # Notes
    ///
    ///  - `jsonparametersobject` holds a single field, workid, that must be included in submissions if provided by the server.
    #[method(name = "submitblock")]
    async fn submit_block(
        &self,
        hex_data: HexData,
        _parameters: Option<SubmitBlockParameters>,
    ) -> Result<SubmitBlockResponse>;

    /// Submits a solved header for a prepared mining candidate.
    ///
    /// The miner must retry with `submitblock` when this method returns `stale-work` or
    /// `candidate-mismatch`.
    #[method(name = "submitsolution")]
    async fn submit_solution(
        &self,
        parameters: SubmitSolutionParameters,
    ) -> Result<SubmitSolutionResponse>;

    /// Returns mining-related information.
    ///
    /// zcashd reference: [`getmininginfo`](https://zcash.github.io/rpc/getmininginfo.html)
    /// method: post
    /// tags: mining
    #[method(name = "getmininginfo")]
    async fn get_mining_info(&self) -> Result<GetMiningInfoResponse>;

    /// Returns the estimated network solutions per second based on the last `num_blocks` before
    /// `height`.
    ///
    /// If `num_blocks` is not supplied, uses 120 blocks. If it is 0 or -1, uses the difficulty
    /// averaging window at `height`, which ZIP 218 widens at NU7.
    /// If `height` is not supplied or is -1, uses the tip height.
    ///
    /// zcashd reference: [`getnetworksolps`](https://zcash.github.io/rpc/getnetworksolps.html)
    /// method: post
    /// tags: mining
    #[method(name = "getnetworksolps")]
    async fn get_network_sol_ps(&self, num_blocks: Option<i32>, height: Option<i32>)
        -> Result<u64>;

    /// Returns the estimated network solutions per second based on the last `num_blocks` before
    /// `height`.
    ///
    /// This method name is deprecated, use [`getnetworksolps`](Self::get_network_sol_ps) instead.
    /// See that method for details.
    ///
    /// zcashd reference: [`getnetworkhashps`](https://zcash.github.io/rpc/getnetworkhashps.html)
    /// method: post
    /// tags: mining
    #[method(name = "getnetworkhashps")]
    async fn get_network_hash_ps(
        &self,
        num_blocks: Option<i32>,
        height: Option<i32>,
    ) -> Result<u64>;

    /// Returns an object containing various state info regarding P2P networking.
    ///
    /// zcashd reference: [`getnetworkinfo`](https://zcash.github.io/rpc/getnetworkinfo.html)
    /// method: post
    /// tags: network
    #[method(name = "getnetworkinfo")]
    async fn get_network_info(&self) -> Result<GetNetworkInfoResponse>;

    /// Returns data about each connected network node.
    ///
    /// zcashd reference: [`getpeerinfo`](https://zcash.github.io/rpc/getpeerinfo.html)
    /// method: post
    /// tags: network
    #[method(name = "getpeerinfo")]
    async fn get_peer_info(&self) -> Result<Vec<PeerInfo>>;

    /// Returns this node's view of the miner mesh.
    ///
    /// The response is a [`GetMinerMeshInfoResponse`] JSON struct: the
    /// gateways recent blocks name, the connection places this node holds for
    /// the best of them, and its v2 peers.
    ///
    /// Zakura-specific.
    /// method: post
    /// tags: network
    ///
    /// # Notes
    ///
    /// A node that prefers gateways, because it mines or sets
    /// `mining.miner_mesh`, counts the gateways that recent best-chain
    /// coinbases name, and while it is synced, v2 networking holds up to ten connection
    /// places that ordinary peers cannot fill for the highest-ranked gateways
    /// it can reach. A relay's template nodes keep their places whether or
    /// not it is synced. Each gateway's `state` is `preferred` when it may fill a
    /// held place, `standby` when it is reachable but ranked below those,
    /// `backoff` when it is known but waiting out a failed dial or a lost
    /// connection, `unmatched` when v2 networking has no usable dial address for it,
    /// and `ambiguous` when v2 networking knows two or more nodes with its ID.
    ///
    /// A relay's template nodes, the ones `mining.miner_mesh_template_nodes`
    /// lists, come first in `gateways` with `template_node` true. Within the
    /// funded places, each keeps a held place whatever its `state`, unless it
    /// is `ambiguous`, and `connected` says whether it is connected now.
    ///
    /// A gateway's `gateway_id` is the 20-byte ID the blocks name it by, the
    /// first 20 bytes of its v2 node ID. Each peer's `node_id` is its full
    /// 32-byte v2 node ID.
    ///
    /// `synced` is evaluated at request time. The ranking and held places reflect
    /// the last update applied by networking and can lag a change in tip freshness.
    ///
    /// `announced_gateways` lists the gateway IDs this node's coinbases name:
    /// its own, or the relay `mining.miner_mesh_gateways` names.
    ///
    /// `window` is null on a node that does not prefer gateways, and `slots`
    /// is null on a node that runs no v2 networking.
    #[method(name = "getminermeshinfo")]
    async fn get_miner_mesh_info(&self) -> Result<GetMinerMeshInfoResponse>;

    /// Requests that a ping be sent to all other nodes, to measure ping time.
    ///
    /// Results provided in getpeerinfo, pingtime and pingwait fields are decimal seconds.
    /// Ping command is handled in queue with all other commands, so it measures processing backlog, not just network ping.
    ///
    /// zcashd reference: [`ping`](https://zcash.github.io/rpc/ping.html)
    /// method: post
    /// tags: network
    #[method(name = "ping")]
    async fn ping(&self) -> Result<()>;

    /// Checks if a zcash transparent address of type P2PKH, P2SH or TEX is valid.
    /// Returns information about the given address if valid.
    ///
    /// zcashd reference: [`validateaddress`](https://zcash.github.io/rpc/validateaddress.html)
    /// method: post
    /// tags: util
    ///
    /// # Parameters
    ///
    /// - `address`: (string, required) The zcash address to validate.
    #[method(name = "validateaddress")]
    async fn validate_address(&self, address: String) -> Result<ValidateAddressResponse>;

    /// Checks if a zcash address of type P2PKH, P2SH, TEX, SAPLING or UNIFIED is valid.
    /// Returns information about the given address if valid.
    ///
    /// zcashd reference: [`z_validateaddress`](https://zcash.github.io/rpc/z_validateaddress.html)
    /// method: post
    /// tags: util
    ///
    /// # Parameters
    ///
    /// - `address`: (string, required) The zcash address to validate.
    ///
    /// # Notes
    ///
    /// - No notes
    #[method(name = "z_validateaddress")]
    async fn z_validate_address(&self, address: String) -> Result<ZValidateAddressResponse>;

    /// Returns the recommended standard fee per logical action, in zatoshis.
    ///
    /// Returns at least 1,000 zatoshis per action, with `version` 0.
    /// Uses Zakura's ZIP 317 marginal fee when it exceeds this floor.
    /// A dynamic estimate can replace this value without changing the parameters or
    /// result shape.
    ///
    /// method: post
    /// tags: wallet
    #[method(name = "getstandardfee")]
    async fn get_standard_fee(&self) -> Result<GetStandardFeeResponse>;

    /// Returns the block subsidy reward of the block at `height`, taking into account the mining slow start.
    /// Returns an error if `height` is less than the height of the first halving for the current network.
    ///
    /// zcashd reference: [`getblocksubsidy`](https://zcash.github.io/rpc/getblocksubsidy.html)
    /// method: post
    /// tags: mining
    ///
    /// # Parameters
    ///
    /// - `height`: (numeric, optional, example=1) Can be any valid current or future height.
    ///
    /// # Notes
    ///
    /// If `height` is not supplied, uses the tip height.
    ///
    /// From the ZIP 234 reissuance start height, the subsidy depends on the parent block's
    /// chain value pools, so `height` must be at most one block above the best chain tip.
    #[method(name = "getblocksubsidy")]
    async fn get_block_subsidy(&self, height: Option<u32>) -> Result<GetBlockSubsidyResponse>;

    /// Returns the proof-of-work difficulty as a multiple of the minimum difficulty.
    ///
    /// zcashd reference: [`getdifficulty`](https://zcash.github.io/rpc/getdifficulty.html)
    /// method: post
    /// tags: blockchain
    #[method(name = "getdifficulty")]
    async fn get_difficulty(&self) -> Result<f64>;

    /// Returns the list of individual payment addresses given a unified address.
    ///
    /// zcashd reference: [`z_listunifiedreceivers`](https://zcash.github.io/rpc/z_listunifiedreceivers.html)
    /// method: post
    /// tags: wallet
    ///
    /// # Parameters
    ///
    /// - `address`: (string, required) The zcash unified address to get the list from.
    ///
    /// # Notes
    ///
    /// - No notes
    #[method(name = "z_listunifiedreceivers")]
    async fn z_list_unified_receivers(
        &self,
        address: String,
    ) -> Result<ZListUnifiedReceiversResponse>;

    /// Invalidates a block if it is not yet finalized, removing it from the non-finalized
    /// state if it is present and rejecting it during contextual validation if it is submitted.
    ///
    /// # Parameters
    ///
    /// - `block_hash`: (hex-encoded block hash, required) The block hash to invalidate.
    // TODO: Invalidate block hashes even if they're not present in the non-finalized state (#9553).
    #[method(name = "invalidateblock")]
    async fn invalidate_block(&self, block_hash: String) -> Result<()>;

    /// Reconsiders a previously invalidated block if it exists in the cache of previously invalidated blocks.
    ///
    /// # Parameters
    ///
    /// - `block_hash`: (hex-encoded block hash, required) The block hash to reconsider.
    #[method(name = "reconsiderblock")]
    async fn reconsider_block(&self, block_hash: String) -> Result<Vec<block::Hash>>;

    /// Treats a block as if it were received before other chain tips with the same work.
    ///
    /// It applies to a current non-finalized chain tip with at least as much work as the best tip.
    /// A later call overrides an earlier one. A chain with more work still wins. For any other
    /// known block, such as a block that is not a chain tip, a finalized block, an invalidated
    /// block, or a tip with less work than the best tip, the call succeeds and changes nothing. An
    /// unknown hash returns error code -5, and a malformed hash returns error code -8.
    ///
    /// The preference is local to this node. It is kept while the block is in any non-finalized
    /// chain or any retained invalidation record. It is forgotten once the block is in neither,
    /// for example when a fork-limit eviction removes it from its last chain, or when its
    /// invalidation record is discarded while it is in no chain. A block downloaded again after
    /// that is not preferred. It is not kept across restarts.
    /// See Bitcoin Core's
    /// [`preciousblock`](https://developer.bitcoin.org/reference/rpc/preciousblock.html).
    ///
    /// # Parameters
    ///
    /// - `block_hash`: (hex-encoded block hash, required) The hash of the block to prefer.
    #[method(name = "preciousblock")]
    async fn precious_block(&self, block_hash: String) -> Result<()>;

    #[method(name = "generate")]
    /// Mine blocks immediately. Returns the block hashes of the generated blocks.
    ///
    /// # Parameters
    ///
    /// - `num_blocks`: (numeric, required, example=1) Number of blocks to be generated.
    ///
    /// # Notes
    ///
    /// Only works if the network of the running zakurad process is `Regtest`.
    ///
    /// zcashd reference: [`generate`](https://zcash.github.io/rpc/generate.html)
    /// method: post
    /// tags: generating
    async fn generate(&self, num_blocks: u32) -> Result<Vec<GetBlockHashResponse>>;

    #[method(name = "addnode")]
    /// Add or remove a node from the address book.
    ///
    /// # Parameters
    ///
    /// - `addr`: (string, required) The address of the node to add or remove.
    /// - `command`: (string, required) The command to execute, either "add", "onetry", or "remove".
    ///
    /// # Notes
    ///
    /// Only the "add" command is currently supported.
    ///
    /// zcashd reference: [`addnode`](https://zcash.github.io/rpc/addnode.html)
    /// method: post
    /// tags: network
    async fn add_node(&self, addr: PeerSocketAddr, command: AddNodeCommand) -> Result<()>;

    /// Returns an OpenRPC schema as a description of this service.
    #[method(name = "rpc.discover")]
    fn openrpc(&self) -> Result<serde_json::Value>;
    /// Returns details about an unspent transaction output.
    ///
    /// zcashd reference: [`gettxout`](https://zcash.github.io/rpc/gettxout.html)
    /// method: post
    /// tags: transaction
    ///
    /// # Parameters
    ///
    /// - `txid`: (string, required, example="mytxid") The transaction ID that contains the output.
    /// - `n`: (number, required) The output index number.
    /// - `include_mempool` (bool, optional, default=true) Whether to include the mempool in the search.
    ///
    /// # Notes
    ///
    /// Returns null for every post-quantum (PQ) output, whose index `n` is at
    /// least the transaction's legacy output count, including an unspent one.
    /// A null response therefore does not mean that a PQ coin was spent. Use
    /// `getaddressutxos` to list a PQ address's unspent coins, or read PQ outputs
    /// from the `pqvout` field of verbose `getrawtransaction`.
    #[method(name = "gettxout")]
    async fn get_tx_out(
        &self,
        txid: String,
        n: u32,
        include_mempool: Option<bool>,
    ) -> Result<GetTxOutResponse>;
}
}

/// RPC method implementations.
#[derive(Clone)]
pub struct RpcImpl<Mempool, State, ReadState, Tip, AddressBook, BlockVerifierRouter, SyncStatus>
where
    Mempool: MempoolService,
    State: StateService,
    ReadState: ReadStateService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
    AddressBook: AddressBookPeers + Clone + Send + Sync + 'static,
    BlockVerifierRouter: BlockVerifierService,
    SyncStatus: ChainSyncStatus + Clone + Send + Sync + 'static,
{
    // Configuration
    //
    /// Zebra's application version, with build metadata.
    build_version: String,

    /// Zebra's RPC user agent.
    user_agent: String,

    /// The configured network for this RPC service.
    network: Network,

    /// Test-only option that makes Zebra say it is at the chain tip,
    /// no matter what the estimated height or local clock is.
    debug_force_finished_sync: bool,

    /// The RPC methods and OpenRPC schema exposed by this instance.
    rpc_surface: RpcSurface,

    /// The estimated last height this release supports, if enforced.
    end_of_support_height: Option<Height>,

    /// The shielded pool freezes, reported by `getblockchaininfo`.
    shielded_pool_freezes: ShieldedPoolFreezes,

    /// The services this node sends in its legacy P2P handshake, reported by `getnetworkinfo`.
    local_services: PeerServices,

    /// Where `getminermeshinfo` reads the miner mesh state.
    miner_mesh: MinerMeshSources,

    // Services
    //
    /// A handle to the mempool service.
    mempool: Mempool,

    /// A handle to the state service.
    state: State,

    /// A handle to the state service.
    read_state: ReadState,

    /// Allows efficient access to the best tip of the blockchain.
    latest_chain_tip: Tip,

    // Tasks
    //
    /// A sender component of a channel used to send transactions to the mempool queue.
    queue_sender: broadcast::Sender<UnminedTx>,

    /// Peer address book.
    address_book: AddressBook,

    /// The last warning or error event logged by the server.
    last_warn_error_log_rx: LoggedLastEvent,

    /// Handler for the `getblocktemplate` RPC.
    gbt: GetBlockTemplateHandler<BlockVerifierRouter, SyncStatus>,
}

/// How long one mining template may take to pass proposal validation.
///
/// Foreground recovery stops waiting at this deadline, because a miner is waiting on it.
/// Speculative preparation cannot stop the work it dispatched, so it reads the same deadline as
/// the point past which a parent's templates cost more than they are worth.
const TEMPLATE_PREPARATION_TIMEOUT: Duration = Duration::from_secs(30);

/// The outcome of validating one server mining template.
enum Preparation {
    /// The template passed proposal validation.
    Prepared(Arc<Block>),
    /// Validation condemned the template itself, so the server must withdraw it.
    Rejected,
    /// The chain moved off the template's parent before validation finished.
    Stale,
    /// Validation did not finish within [`TEMPLATE_PREPARATION_TIMEOUT`].
    TimedOut,
    /// Validation failed for a local reason that does not condemn the template.
    Failed(zakura_consensus::BoxError),
}

/// Runs one template's proposal validation to completion.
///
/// This semantically verifies every transaction in the template's proposal block. Nothing here is
/// cancellable. A caller that stops waiting leaves this running, which is why callers must account
/// for it rather than assume it stopped.
async fn verify_server_template<BlockVerifierRouter>(
    verifier: BlockVerifierRouter,
    template: QueuedTemplate,
    source: zakura_consensus::PreparedCandidateSource,
) -> Preparation
where
    BlockVerifierRouter: BlockVerifierService,
{
    let QueuedTemplate {
        work_id,
        previous_block_hash: parent,
        block,
    } = template;
    let Some(block) = block else {
        tracing::warn!(%work_id, "server mining template cannot form a proposal");
        return Preparation::Rejected;
    };

    // Do not start a verification whose answer nobody will use.
    if zakura_chain::shutdown::is_shutting_down() {
        return Preparation::Stale;
    }

    let request = zakura_consensus::Request::Prepare {
        block: block.clone().into(),
        source,
    };

    match verifier.oneshot(request).await {
        Ok(_hash) => Preparation::Prepared(block),
        Err(error) => {
            let rejects_template = rejects_template(&error);
            tracing::debug!(
                ?error,
                %work_id,
                ?parent,
                rejects_template,
                "mining candidate preparation failed"
            );
            if rejects_template {
                Preparation::Rejected
            } else {
                Preparation::Failed(error)
            }
        }
    }
}

/// Dispatches one speculative preparation onto a detached task.
///
/// The verification runs in its own task, so nothing the caller does stops it: dropping a tower
/// future leaves the work its request already dispatched running. The join handle is therefore
/// the only honest signal that the computation is over, and the caller must not start another
/// preparation until it resolves.
///
/// Returns `None`, having dispatched nothing, when the chain has already left this template's
/// parent. A template can go stale while it waits its turn, and preparing it then would hold the
/// one speculative worker away from a template a miner could still use.
fn start_speculative_preparation<BlockVerifierRouter, Tip>(
    verifier: BlockVerifierRouter,
    template: &QueuedTemplate,
    latest_chain_tip: Tip,
) -> Option<tokio::task::JoinHandle<Preparation>>
where
    BlockVerifierRouter: BlockVerifierService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
{
    if latest_chain_tip.best_tip_hash() != Some(template.previous_block_hash) {
        return None;
    }

    Some(tokio::spawn(
        verify_server_template(
            verifier,
            template.clone(),
            zakura_consensus::PreparedCandidateSource::SpeculativeTemplate,
        )
        .in_current_span(),
    ))
}

/// Validates one template in the foreground, for a caller that needs the answer now.
///
/// Unlike speculative preparation this is ordinary validation: a miner is waiting on it, so it
/// runs whatever the speculation breaker says.
async fn prepare_server_template<BlockVerifierRouter, Tip>(
    verifier: BlockVerifierRouter,
    template: &BlockTemplateResponse,
    latest_chain_tip: Tip,
    network: &Network,
) -> Preparation
where
    BlockVerifierRouter: BlockVerifierService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
{
    let parent = template.previous_block_hash;
    let mut tip = latest_chain_tip;
    let stale = async {
        loop {
            tip.mark_best_tip_seen();
            if tip.best_tip_hash() != Some(parent) {
                break;
            }
            if tip.best_tip_changed().await.is_err() {
                break;
            }
        }
    };

    tokio::select! {
        biased;
        _ = stale => Preparation::Stale,
        result = tokio::time::timeout(
            TEMPLATE_PREPARATION_TIMEOUT,
            verify_server_template(verifier, QueuedTemplate::new(template, network), zakura_consensus::PreparedCandidateSource::ServerTemplate),
        ) => result.unwrap_or(Preparation::TimedOut),
    }
}

/// Prepares one queued server template, and returns once its computation is over.
///
/// Returning is the signal that the speculative worker is free again, so this must not return
/// while work it dispatched is still running. See [`RpcImpl::prepare_template_in_background`].
async fn prepare_one_server_template<BlockVerifierRouter, Tip, SyncStatus>(
    gbt: &GetBlockTemplateHandler<BlockVerifierRouter, SyncStatus>,
    verifier: BlockVerifierRouter,
    template: &QueuedTemplate,
    latest_chain_tip: &Tip,
    network: &Network,
) where
    BlockVerifierRouter: BlockVerifierService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
    SyncStatus: ChainSyncStatus + Clone + Send + Sync + 'static,
{
    let parent = template.previous_block_hash;
    let work_id = &template.work_id;

    // Once a parent needs recovery, only foreground-validated fallback work may be published.
    // Discard its queued speculative preparations.
    if gbt.template_rejections.borrow().needs_fallback() {
        return;
    }
    if !gbt.speculation_breaker.allows(parent) {
        metrics::counter!("mining.template_preparation.declined").increment(1);
        return;
    }

    let Some(computation) =
        start_speculative_preparation(verifier, template, latest_chain_tip.clone())
    else {
        // The chain left this template's parent while it waited its turn.
        metrics::counter!("mining.template_preparation.stale_before_dispatch").increment(1);
        return;
    };

    let started = tokio::time::Instant::now();
    let outcome = computation.await;
    let elapsed = started.elapsed();

    // The deadline classifies the cost; it does not stop the work, so it is read once the
    // computation is actually over. An answer that arrives late still counts: withdrawing an
    // invalid template late is better than never withdrawing it.
    if elapsed >= TEMPLATE_PREPARATION_TIMEOUT {
        // This parent's templates cost more than the deadline allows. Stop speculating on it
        // until the chain moves on, instead of paying that cost again for every template built
        // on it.
        gbt.speculation_breaker.trip(parent);
        metrics::counter!("mining.template_preparation.timed_out").increment(1);
        tracing::debug!(
            ?elapsed,
            %work_id,
            ?parent,
            "a server mining template overran its preparation deadline"
        );
    }

    match outcome {
        Ok(Preparation::Prepared(block)) => {
            gbt.prepared_candidates().insert(
                block,
                work_id,
                zakura_consensus::PreparedCandidateSource::ServerTemplate,
                network,
            );
            gbt.template_rejections
                .send_if_modified(|state| state.mark_prepared(parent, work_id));
        }
        Ok(Preparation::Rejected) => {
            gbt.template_rejections.send_if_modified(|state| {
                // A reorg away from this parent and back leaves the rejection state naming
                // another parent while this validation finishes. Re-point it when the chain is
                // back here, so the rejection is recorded rather than silently dropped.
                if state.parent != Some(parent) && latest_chain_tip.best_tip_hash() == Some(parent)
                {
                    state.set_parent(parent);
                }
                state.reject(parent, work_id)
            });
            metrics::counter!("mining.template_preparation.rejected").increment(1);
        }
        // The background path has no inner deadline, so `TimedOut` cannot reach here: both
        // remaining outcomes mean the node gave up before it had an answer.
        Ok(Preparation::Stale | Preparation::TimedOut) => {
            metrics::counter!("mining.template_preparation.cancelled").increment(1);
        }
        Ok(Preparation::Failed(error)) => {
            tracing::debug!(
                ?error,
                %work_id,
                ?parent,
                "background mining candidate preparation failed"
            );
        }
        Err(error) => {
            tracing::warn!(?error, "template preparation task did not finish");
        }
    }
}

/// Whether a preparation error condemns the template rather than the node's local state.
fn rejects_template(error: &zakura_consensus::BoxError) -> bool {
    error
        .downcast_ref::<zakura_consensus::VerifyBlockError>()
        .or_else(
            || match error.downcast_ref::<zakura_consensus::RouterError>() {
                Some(zakura_consensus::RouterError::Block { source }) => Some(source.as_ref()),
                _ => None,
            },
        )
        .is_some_and(zakura_consensus::VerifyBlockError::rejects_template)
}

/// Whether a solve may publish over BPv1 before state admission, once its parent is the best
/// tip and its proof of work holds.
///
/// Only a compact solve of a server template qualifies. Peers close a session that sends an
/// invalid header, so the solve must keep the prepared time: preparation checked that header
/// against the parent's time and difficulty rules, and the proof of work check covers the nonce
/// and solution.
/// Networks that waive proof of work wait for commit.
fn may_publish_bpv1_early(
    submission: MinedBlockSubmission,
    keeps_prepared_time: bool,
    network: &Network,
) -> bool {
    submission == MinedBlockSubmission::CompactHeader
        && keeps_prepared_time
        && !network.disable_pow()
}

/// Whether a solve that [`may_publish_bpv1_early`] admits can publish over BPv1 now. It can when
/// its parent is the best tip, `best_tip_hash`, and `header` passes the context-free proof of work
/// checks on `network`. Otherwise it publishes after state admission.
fn extends_best_tip_with_valid_pow(
    best_tip_hash: Option<block::Hash>,
    header: &Header,
    network: &Network,
    height: &Height,
    hash: &block::Hash,
) -> bool {
    best_tip_hash == Some(header.previous_block_hash)
        && !network.disable_pow()
        && zakura_consensus::proof_of_work_is_valid(header, network, height, hash)
}

/// A type alias for the last event logged by the server.
pub type LoggedLastEvent = watch::Receiver<Option<(String, tracing::Level, chrono::DateTime<Utc>)>>;

impl<Mempool, State, ReadState, Tip, AddressBook, BlockVerifierRouter, SyncStatus> fmt::Debug
    for RpcImpl<Mempool, State, ReadState, Tip, AddressBook, BlockVerifierRouter, SyncStatus>
where
    Mempool: MempoolService,
    State: StateService,
    ReadState: ReadStateService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
    AddressBook: AddressBookPeers + Clone + Send + Sync + 'static,
    BlockVerifierRouter: BlockVerifierService,
    SyncStatus: ChainSyncStatus + Clone + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Skip fields without Debug impls, and skip channels
        f.debug_struct("RpcImpl")
            .field("build_version", &self.build_version)
            .field("user_agent", &self.user_agent)
            .field("network", &self.network)
            .field("debug_force_finished_sync", &self.debug_force_finished_sync)
            .field("local_services", &self.local_services)
            .field("getblocktemplate", &self.gbt)
            .finish()
    }
}

impl<Mempool, State, ReadState, Tip, AddressBook, BlockVerifierRouter, SyncStatus>
    RpcImpl<Mempool, State, ReadState, Tip, AddressBook, BlockVerifierRouter, SyncStatus>
where
    Mempool: MempoolService,
    State: StateService,
    ReadState: ReadStateService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
    AddressBook: AddressBookPeers + Clone + Send + Sync + 'static,
    BlockVerifierRouter: BlockVerifierService,
    SyncStatus: ChainSyncStatus + Clone + Send + Sync + 'static,
{
    /// Create a new instance of the RPC handler.
    //
    // TODO:
    // - put some of the configs or services in their own struct?
    #[allow(clippy::too_many_arguments)]
    pub fn new<VersionString, UserAgentString>(
        network: Network,
        mining_config: config::mining::Config,
        debug_force_finished_sync: bool,
        build_version: VersionString,
        user_agent: UserAgentString,
        mempool: Mempool,
        state: State,
        read_state: ReadState,
        block_verifier_router: BlockVerifierRouter,
        sync_status: SyncStatus,
        latest_chain_tip: Tip,
        address_book: AddressBook,
        last_warn_error_log_rx: LoggedLastEvent,
        mined_block_sender: Option<mpsc::UnboundedSender<EarlyMinedBlock>>,
    ) -> (Self, JoinHandle<()>)
    where
        VersionString: ToString + Clone + Send + 'static,
        UserAgentString: ToString + Clone + Send + 'static,
    {
        let (runner, queue_sender) = Queue::start();

        let mut build_version = build_version.to_string();
        let user_agent = user_agent.to_string();

        // Match zcashd's version format, if the version string has anything in it
        if !build_version.is_empty() && !build_version.starts_with('v') {
            build_version.insert(0, 'v');
        }

        let gbt = GetBlockTemplateHandler::new(
            &network,
            mining_config.clone(),
            block_verifier_router,
            sync_status,
            mined_block_sender,
        );

        let rpc_impl = RpcImpl {
            build_version,
            user_agent,
            network: network.clone(),
            debug_force_finished_sync,
            rpc_surface: RpcSurface::Full,
            end_of_support_height: None,
            shielded_pool_freezes: ShieldedPoolFreezes::builtin(&network),
            local_services: PeerServices::NODE_NETWORK,
            miner_mesh: MinerMeshSources::default(),
            mempool: mempool.clone(),
            state: state.clone(),
            read_state: read_state.clone(),
            latest_chain_tip: latest_chain_tip.clone(),
            queue_sender,
            address_book,
            last_warn_error_log_rx,
            gbt,
        };

        // run the process queue
        let rpc_tx_queue_task_handle = spawn_erased(
            runner
                .run(mempool, read_state, latest_chain_tip, network)
                .in_current_span(),
        );

        (rpc_impl, rpc_tx_queue_task_handle)
    }

    /// Returns a reference to the configured network.
    pub fn network(&self) -> &Network {
        &self.network
    }

    /// Returns whether background validation rejected this server work ID.
    #[cfg(test)]
    pub fn mining_template_rejected(&self, work_id: &str) -> bool {
        self.gbt.template_rejections.borrow().contains(work_id)
    }

    /// Returns whether this work passed proposal validation on the current parent.
    pub fn mining_template_prepared(&self, work_id: &str) -> bool {
        self.gbt.template_rejections.borrow().is_prepared(work_id)
    }

    /// Returns whether rejection or conservative recovery withdrew this work.
    pub fn mining_template_withdrawn(&self, work_id: &str) -> bool {
        self.gbt.template_rejections.borrow().withdrawn(work_id)
    }

    /// Waits for withdrawal of `work_id`, including a rejection that preceded subscription.
    ///
    /// Never resolves without active work, so a caller can select on it unconditionally.
    pub async fn wait_for_mining_template_withdrawal(&self, work_id: Option<&str>) {
        let Some(work_id) = work_id else {
            return std::future::pending().await;
        };
        let mut rejections = self.gbt.template_rejections.subscribe();
        let revision = rejections.borrow().revision;
        loop {
            let withdrawn = {
                let state = rejections.borrow_and_update();
                // A parent change can clear a rejection before this waiter observes it.
                // Keep the revision so clearing the work sets cannot erase that notification.
                state.withdrawn(work_id)
                    || (state.revision != revision && !state.is_prepared(work_id))
            };
            if withdrawn {
                return;
            }
            if rejections.changed().await.is_err() {
                return;
            }
        }
    }

    /// Builds a template, on the blocking pool when it needs a proof, and maps construction or
    /// worker failures to RPC errors.
    ///
    /// Also returns how long the build waited to start and how long it ran.
    ///
    /// `bpv1_proposer` comes from the same
    /// [`GetBlockTemplateHandler::template_bpv1_proposer`] answer that sized the selection of
    /// `mempool_txs`, so the build never adds a commitment output the selection did not reserve.
    ///
    /// An empty template keeps `precomputed_coinbase` when the coinbase carries the BPv1
    /// commitment this template needs, or none when it needs none.
    #[allow(clippy::too_many_arguments)]
    async fn build_mining_template(
        &self,
        precomputed_coinbase: Option<types::get_block_template::PrecomputedCoinbase>,
        miner_params: &types::get_block_template::MinerParams,
        chain_info: &zakura_state::GetBlockTemplateChainInfo,
        long_poll_id: types::long_poll::LongPollId,
        mempool_txs: Vec<types::get_block_template::zip317::SelectedMempoolTx>,
        submit_old: Option<bool>,
        bpv1_proposer: Option<Arc<dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook>>,
    ) -> Result<(BlockTemplateResponse, BuildTimes)> {
        // An empty body's `C` does not depend on the parent, so the commitment matches the
        // precomputed one unless BPv1 eligibility changed. Preparing it again registers the body
        // under this parent's light-client root. The empty body's encoding is a few hashes, so
        // it runs here.
        let precomputed_coinbase = precomputed_coinbase
            .filter(|_| mempool_txs.is_empty())
            .filter(|precomputed| {
                let bpv1_commitment = bpv1_proposer.as_ref().and_then(|proposer| {
                    let height = chain_info.tip_height.next().ok()?;
                    types::get_block_template::bpv1_template_commitment(
                        proposer.as_ref(),
                        chain_info.chain_history_root,
                        height,
                        &[],
                    )
                });
                bpv1_commitment == precomputed.bpv1_commitment
            });
        // An empty template with a completed coinbase has no proof work to queue.
        if let Some(precomputed) = precomputed_coinbase {
            let started = std::time::Instant::now();
            let template = BlockTemplateResponse::new_internal(
                &self.network,
                Some(precomputed.coinbase),
                miner_params,
                chain_info,
                long_poll_id,
                mempool_txs,
                submit_old,
                None,
            )
            .map_misc_error()?;
            let times = BuildTimes {
                wait: Duration::ZERO,
                run: started.elapsed(),
            };
            return Ok((template, times));
        }

        // When BPv1 encoding is active, run template construction
        // on the blocking pool (`TemplateBuildWork::Proof`) even for transparent
        // miners so Reed–Solomon encoding never blocks an async worker thread.
        let work = if bpv1_proposer.is_some() {
            TemplateBuildWork::Proof
        } else {
            match chain_info.tip_height.next() {
                Ok(height) => TemplateBuildWork::for_coinbase(&self.network, height, miner_params),
                // A parent with no next height leaves no proof to create, and the build rejects
                // it.
                Err(_) => TemplateBuildWork::ProofFree,
            }
        };
        let network = self.network.clone();
        let miner_params = miner_params.clone();
        let chain_info = chain_info.clone();
        let requested = std::time::Instant::now();
        let (template, times) = self
            .gbt
            .run_template_build(work, move || {
                let started = std::time::Instant::now();
                let template = BlockTemplateResponse::new_internal(
                    &network,
                    None,
                    &miner_params,
                    &chain_info,
                    long_poll_id,
                    mempool_txs,
                    submit_old,
                    bpv1_proposer.as_ref(),
                );
                let times = BuildTimes {
                    wait: started.saturating_duration_since(requested),
                    run: started.elapsed(),
                };
                (template, times)
            })
            .await?;
        Ok((template.map_misc_error()?, times))
    }

    /// Points the rejection state at `tip_hash` and returns it, unless the chain moved on.
    ///
    /// Returns `None` when `latest_chain_tip` no longer agrees with the tip a template is being
    /// built on, so the caller must fetch the chain state again.
    ///
    /// The tip is checked while the rejection state is locked, because `set_parent` clears every
    /// rejection recorded for the parent it replaces. Holding the lock across the check stops two
    /// concurrent requests interleaving their checks and writes, so a request that already lost
    /// the tip cannot erase the withdrawals of the parent that replaced it. `rejections` is both
    /// the snapshot the caller works from and the marker of what it has seen, taken together so a
    /// rejection published in between cannot be acknowledged unread.
    fn track_template_parent(
        &self,
        tip_hash: block::Hash,
        rejections: &mut watch::Receiver<types::get_block_template::TemplateRejections>,
    ) -> Option<types::get_block_template::TemplateRejections> {
        let mut tip_is_current = true;
        self.gbt.template_rejections.send_if_modified(|state| {
            if self
                .latest_chain_tip
                .best_tip_hash()
                .is_some_and(|tip| tip != tip_hash)
            {
                tip_is_current = false;
                return false;
            }

            let changed = state.parent != Some(tip_hash);
            state.set_parent(tip_hash);
            changed
        });

        tip_is_current.then(|| rejections.borrow_and_update().clone())
    }

    /// Returns the template to publish, recovering an empty one when this parent needs a fallback.
    ///
    /// Returns `Ok(None)` when the template was superseded while it was being built: the tip
    /// moved, a concurrent caller selected a newer parent, or the rejection revision changed
    /// outside fallback mode. The caller must rebuild from fresh state rather than surface a
    /// transient error to the miner.
    async fn finish_mining_template(
        &self,
        template: BlockTemplateResponse,
        chain_info: &zakura_state::GetBlockTemplateChainInfo,
        miner_params: &types::get_block_template::MinerParams,
    ) -> Result<Option<GetBlockTemplateResponse>> {
        let mut state = self.gbt.template_rejections.borrow().clone();

        // Transaction selection ran after the chain state was fetched, so re-check both the
        // rejection state's parent and the chain tip itself: neither request retargets the other.
        if state.parent != Some(chain_info.tip_hash)
            || self
                .latest_chain_tip
                .best_tip_hash()
                .is_some_and(|tip| tip != chain_info.tip_hash)
            || (!state.needs_fallback() && state.revision != template.long_poll_id.revision)
        {
            return Ok(None);
        }

        if !state.needs_fallback() {
            let queued = QueuedTemplate::new(&template, &self.network);
            if let Some(block) = &queued.block {
                self.gbt
                    .prepared_candidates()
                    .remember_template(&queued.work_id, block.clone());
            }
            self.prepare_template_in_background(queued);
            // A rejection can land between the snapshot above and this point, which would leave
            // this brand-new work withdrawn the moment it reaches the miner. Recover instead.
            state = self.gbt.template_rejections.borrow().clone();
            if !state.needs_fallback() {
                return Ok(Some(template.into()));
            }
        }

        if state.saturated {
            return Err(ErrorObject::new(
                0,
                "template rejection limit reached; wait for a new tip",
            ));
        }

        self.recover_template(template, chain_info, miner_params, &state)
            .await
    }

    /// Returns the BPv1 proposer for a template with no mempool transactions.
    ///
    /// Such a template has no selection, and the commitment output always fits beside its
    /// coinbase, so this is the template's only eligibility decision.
    fn empty_template_bpv1_proposer(
        &self,
        chain_info: &zakura_state::GetBlockTemplateChainInfo,
    ) -> Option<Arc<dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook>> {
        let height = chain_info.tip_height.next().ok()?;
        self.gbt.template_bpv1_proposer(height)
    }

    /// Builds the coinbase-only template a long poll returns once it sees a new tip.
    ///
    /// Miners want work on the new tip before the mempool has caught up with it, so this
    /// template has no mempool transactions and an ID that names none. The client's next long
    /// poll then returns the full template as soon as the mempool has any. Returns `Ok(None)`
    /// when the template was superseded, like [`Self::finish_mining_template`].
    ///
    /// Traces the returned template under `request_id`.
    async fn new_tip_template(
        &self,
        request_id: u64,
        precomputed_coinbase: Option<types::get_block_template::PrecomputedCoinbase>,
        miner_params: &types::get_block_template::MinerParams,
        chain_info: &zakura_state::GetBlockTemplateChainInfo,
        rejection_state: &types::get_block_template::TemplateRejections,
        client_long_poll_id: Option<&types::long_poll::LongPollId>,
    ) -> Result<Option<GetBlockTemplateResponse>> {
        let mut long_poll_id = LongPollInput::new(
            chain_info.tip_height,
            chain_info.tip_hash,
            chain_info.max_time,
            vec![],
        )
        .generate_id();
        long_poll_id.revision = rejection_state.revision;
        let submit_old = client_long_poll_id.map(|old| long_poll_id.submit_old(old));

        // After ZIP 234 activation the coinbase proof must wait for the new parent's pools, so
        // the build runs off the async worker to let other RPC requests continue.
        let (template, build_times) = self
            .build_mining_template(
                precomputed_coinbase,
                miner_params,
                chain_info,
                long_poll_id,
                vec![],
                submit_old,
                self.empty_template_bpv1_proposer(chain_info),
            )
            .await?;
        let response = self
            .finish_mining_template(template, chain_info, miner_params)
            .await?;
        if let Some(GetBlockTemplateResponse::TemplateMode(template)) = &response {
            self.gbt
                .trace
                .empty_returned(request_id, template, build_times);
        }
        Ok(response)
    }

    /// Validates an empty replacement template in the foreground and publishes it.
    ///
    /// A recovered template is the only work this parent may still hand out, so it is validated
    /// before it is returned, and only published if the context it was validated against still
    /// holds.
    async fn recover_template(
        &self,
        template: BlockTemplateResponse,
        chain_info: &zakura_state::GetBlockTemplateChainInfo,
        miner_params: &types::get_block_template::MinerParams,
        state: &types::get_block_template::TemplateRejections,
    ) -> Result<Option<GetBlockTemplateResponse>> {
        let mut long_poll_id = template.long_poll_id;
        // A miner holding work from an earlier revision must not resubmit it.
        let submit_old = if long_poll_id.revision != state.revision {
            Some(false)
        } else {
            template.submit_old
        };
        long_poll_id.revision = state.revision;
        let (template, _) = self
            .build_mining_template(
                None,
                miner_params,
                chain_info,
                long_poll_id,
                vec![],
                submit_old,
                self.empty_template_bpv1_proposer(chain_info),
            )
            .await?;

        self.validate_foreground_template(template, chain_info, state)
            .await
    }

    async fn validate_foreground_template(
        &self,
        template: BlockTemplateResponse,
        chain_info: &zakura_state::GetBlockTemplateChainInfo,
        state: &types::get_block_template::TemplateRejections,
    ) -> Result<Option<GetBlockTemplateResponse>> {
        // One deadline covers validation and the committed-tip check that follows it, so a slow
        // validation cannot hand the tip read an already-expired budget.
        let deadline = tokio::time::Instant::now() + TEMPLATE_PREPARATION_TIMEOUT;
        let preparation = prepare_server_template(
            self.gbt.block_verifier_router(),
            &template,
            self.latest_chain_tip.clone(),
            &self.network,
        )
        .await;
        if matches!(preparation, Preparation::Stale) {
            return Ok(None);
        }

        // A fallback must still belong to the context it was validated against. Check that and
        // record success under one write lock, so a rejection cannot land between the two and
        // leave this work marked prepared for a stale parent.
        let prepared = matches!(preparation, Preparation::Prepared(_));
        let mut current_context = false;
        self.gbt.template_rejections.send_if_modified(|current| {
            if self.recovery_context_changed(current, state, &template, chain_info.tip_hash) {
                return false;
            }
            current_context = true;
            prepared && current.mark_prepared(chain_info.tip_hash, template.work_id())
        });
        if !current_context {
            return Ok(None);
        }

        let error = match preparation {
            Preparation::Prepared(block) => {
                self.gbt.prepared_candidates().insert(
                    block,
                    template.work_id(),
                    zakura_consensus::PreparedCandidateSource::ServerTemplate,
                    &self.network,
                );
                return Ok(Some(template.into()));
            }
            Preparation::Rejected => {
                "empty template recovery was rejected; wait for a new tip".to_string()
            }
            Preparation::TimedOut => "empty template recovery timed out; retry".to_string(),
            Preparation::Failed(error) => error.to_string(),
            Preparation::Stale => unreachable!("a stale recovery returns before this point"),
        };

        // State commits precede tip notifications, so a proposal can fail against a parent that
        // both watches still name. Confirm against committed state before surfacing an error the
        // miner can do nothing about. A failed or late tip read reports the validation error.
        let committed_tip = tokio::time::timeout_at(
            deadline,
            call_service(self.read_state.clone(), zakura_state::ReadRequest::Tip),
        )
        .await;
        match committed_tip {
            Ok(Ok(zakura_state::ReadResponse::Tip(Some((_, tip)))))
                if tip != chain_info.tip_hash =>
            {
                Ok(None)
            }
            Ok(Ok(zakura_state::ReadResponse::Tip(_))) | Ok(Err(_)) | Err(_) => {
                Err(ErrorObject::new(0, error))
            }
            Ok(Ok(_)) => unreachable!("unmatched response to a tip request"),
        }
    }

    /// Whether anything a recovered template was validated against has moved on since.
    fn recovery_context_changed(
        &self,
        current: &types::get_block_template::TemplateRejections,
        state: &types::get_block_template::TemplateRejections,
        template: &BlockTemplateResponse,
        tip_hash: block::Hash,
    ) -> bool {
        // Another rejection landed on this parent, or withdrew this very work.
        current.parent != state.parent
            || current.revision != state.revision
            || current.contains(template.work_id())
            // The chain moved off the parent this template was built on.
            || self
                .latest_chain_tip
                .best_tip_hash()
                .is_some_and(|tip| tip != tip_hash)
    }

    /// Validates queued server templates in the background, newest first.
    ///
    /// # Compute bound
    ///
    /// Speculative preparation is work nobody asked for, so it must never be able to accumulate.
    /// Two properties bound it, and both are load-bearing:
    ///
    /// - `TemplatePreparationQueue` admits one loop and holds one pending template. The loop's
    ///   `PreparationWorker` releases that slot however the loop ends.
    /// - [`prepare_one_server_template`] waits for each preparation's *computation* to finish,
    ///   not merely for an answer the node can still use. A deadline or a tip change does not
    ///   stop the verification that was dispatched, so taking the next template then would leave
    ///   two verifications in flight. Repeating that is how a stream of tip changes turns
    ///   speculation into unbounded work.
    ///
    /// Together they hold speculative preparation to one verification in flight at any moment.
    /// A preparation that never returns therefore stops speculation entirely, which is the safe
    /// direction: ordinary submission and foreground recovery do not go through here.
    fn prepare_template_in_background(&self, template: QueuedTemplate) {
        let Some((template, mut worker)) = self.gbt.queue_template_preparation(template) else {
            metrics::counter!("mining.template_preparation.coalesced").increment(1);
            return;
        };
        let network = self.network.clone();
        let verifier = self.gbt.block_verifier_router();
        let gbt = self.gbt.clone();
        let latest_chain_tip = self.latest_chain_tip.clone();
        tokio::spawn(
            async move {
                let mut template = template;
                loop {
                    // Recheck everything that may have changed while the previous template was
                    // being prepared, before spending anything on this one.
                    if zakura_chain::shutdown::is_shutting_down() {
                        break;
                    }

                    prepare_one_server_template(
                        &gbt,
                        verifier.clone(),
                        &template,
                        &latest_chain_tip,
                        &network,
                    )
                    .await;

                    let Some(next) = worker.next() else {
                        break;
                    };
                    template = next;
                }
            }
            .in_current_span(),
        );
    }

    async fn run_mined_block_lifecycle(
        &self,
        block: Arc<Block>,
        submitted_at: std::time::Instant,
        submission: MinedBlockSubmission,
        server_transactions_size: Option<usize>,
        keeps_prepared_time: bool,
    ) -> Result<SubmitBlockResponse> {
        let block_verifier_router = self.gbt.block_verifier_router();
        let height = block
            .coinbase_height()
            .ok_or_error(0, "coinbase height not found")?;
        let block_hash = block.hash();
        let submission_guard = match self.gbt.reserve_mined_submission(block_hash) {
            Ok(submission) => submission,
            Err(response) => return Ok(response.into()),
        };
        // Block gossip sizes its advert fan-out from this. Sizing walks every transaction, so it
        // runs only after the reservation rejects duplicate and over-capacity submissions. A
        // prepared server template already knows the size of its transactions.
        let size = match server_transactions_size {
            Some(transactions_size) => block
                .header
                .zcash_serialized_size()
                .saturating_add(transactions_size),
            None => block.zcash_serialized_size(),
        };
        let bpv1_proposer = self.gbt.bpv1_proposer();
        let check_early_bpv1 =
            (may_publish_bpv1_early(submission, keeps_prepared_time, &self.network)
                && bpv1_proposer.is_some()
                && server_transactions_size.is_some())
            .then(|| {
                let tip = self.latest_chain_tip.clone();
                let network = self.network.clone();
                let header = block.header.clone();
                Box::new(move || {
                    extends_best_tip_with_valid_pow(
                        tip.best_tip_hash(),
                        &header,
                        &network,
                        &height,
                        &block_hash,
                    )
                }) as Box<dyn Fn() -> bool + Send + Sync>
            });
        let lifecycle = submission_lifecycle::Submission {
            block,
            hash: block_hash,
            height,
            size,
            submitted_at,
            method: submission,
            reservation: submission_guard,
        }
        .spawn(
            block_verifier_router,
            self.gbt.mined_block_sender(),
            submission_lifecycle::RelayPolicy::AfterStateAdmission {
                pending_blocks: self.gbt.pending_blocks(),
                optimistic_block_inventory: self.gbt.optimistic_block_inventory(),
                bpv1_proposer,
                check_early_bpv1,
            },
            move |outcome| {
                let submission_lifecycle::VerificationOutcome::Completed(result) =
                    outcome.verification
                else {
                    unreachable!("ordinary submissions use the verifier's existing deadlines")
                };
                if result.is_err() && outcome.relay.requested {
                    metrics::counter!("mining.optimistic_inventory.post_admission_failures")
                        .increment(1);
                    tracing::warn!(
                        ?block_hash,
                        ?height,
                        "mined block failed contextual commit after state admission"
                    );
                }
                result
            },
        );

        let block_verifier_router_response = lifecycle.await.map_err(|error| {
            ErrorObject::new(
                ErrorCode::InternalError,
                format!("mined block lifecycle task failed: {error}"),
            )
        })?;

        Self::mined_block_response(
            block_verifier_router_response,
            block_hash,
            height,
            submission,
        )
    }

    fn mined_block_response(
        block_verifier_router_response: std::result::Result<block::Hash, tower::BoxError>,
        block_hash: block::Hash,
        height: Height,
        submission: MinedBlockSubmission,
    ) -> Result<SubmitBlockResponse> {
        let chain_error = match block_verifier_router_response {
            // Acceptance means local commitment, including a side chain. It does not
            // promise best-chain selection or delivery to any peer.
            Ok(hash) => {
                tracing::info!(
                    ?hash,
                    ?height,
                    method = submission.rpc_method(),
                    "mined block accepted"
                );
                return Ok(SubmitBlockResponse::Accepted);
            }

            // Turns BoxError into Result<VerifyChainError, BoxError>,
            // by downcasting from Any to VerifyChainError.
            Err(box_error) => {
                let error = box_error
                    .downcast::<RouterError>()
                    .map(|boxed_chain_error| *boxed_chain_error);

                tracing::info!(
                    ?error,
                    ?block_hash,
                    ?height,
                    method = submission.rpc_method(),
                    "mined block failed verification"
                );

                error
            }
        };

        let response = match chain_error {
            Ok(source) if source.is_duplicate_request() => SubmitBlockErrorResponse::Duplicate,
            Ok(source)
                if submission == MinedBlockSubmission::TrustedBlock
                    && source.is_verification_unavailable() =>
            {
                SubmitBlockErrorResponse::Inconclusive
            }
            Ok(RouterError::Block { source })
                if matches!(
                    source.as_ref(),
                    zakura_consensus::VerifyBlockError::Commit(
                        zakura_state::CommitBlockError::MissingMinedParent
                            | zakura_state::CommitBlockError::QueueFull
                    )
                ) =>
            {
                SubmitBlockErrorResponse::Inconclusive
            }

            // Currently, these match arms return Reject for the older duplicate in a queue,
            // but queued duplicates should be DuplicateInconclusive.
            //
            // Optional TODO (#5487):
            // - DuplicateInconclusive: turn these non-finalized state duplicate block errors
            //   into BlockError enum variants, and handle them as DuplicateInconclusive:
            //   - "block already sent to be committed to the state"
            //   - "replaced by newer request"
            // - keep the older request in the queue,
            //   and return a duplicate error for the newer request immediately.
            //   This improves the speed of the RPC response.
            //
            // Checking the download queues and BlockVerifierRouter buffer for duplicates
            // might require architectural changes to Zebra, so we should only do it
            // if mining pools really need it.
            Ok(_verify_chain_error) => SubmitBlockErrorResponse::Rejected,

            // A closed verifier buffer can fail readiness without returning a block verdict.
            Err(_) if submission == MinedBlockSubmission::TrustedBlock => {
                SubmitBlockErrorResponse::Inconclusive
            }
            Err(_unknown_error_type) => SubmitBlockErrorResponse::Rejected,
        };

        Ok(response.into())
    }

    /// Shares one pending-block registry with peer serving.
    pub fn with_pending_blocks(mut self, pending_blocks: PendingBlockRegistry) -> Self {
        self.gbt.set_pending_blocks(pending_blocks);
        self
    }

    /// Attaches the optional BPv1 proposer hook for template-time commitment
    /// embedding and solved-block publication.
    pub fn with_bpv1_proposer(
        mut self,
        proposer: Arc<dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook>,
    ) -> Self {
        self.gbt.set_bpv1_proposer(proposer);
        self
    }

    /// Writes a `mining_template.jsonl` row to `trace` for each stage of the
    /// `getblocktemplate` path from a new tip to a returned template.
    pub fn with_template_trace(mut self, trace: JsonlEventEmitter) -> Self {
        self.gbt.trace = MiningTemplateTrace(trace);
        self
    }

    /// Makes every coinbase this node builds name the gateway in `commitment`.
    ///
    /// When `mining.miner_mesh` is set, the node passes the gateway
    /// `mining.miner_mesh_gateways` names, or else its own v2 node ID.
    pub fn with_mesh_commitment(mut self, commitment: MinerMeshCommitment) -> Self {
        self.gbt.set_mesh_commitment(commitment);
        self
    }

    /// Makes every coinbase this node builds pay the miner address's transparent receiver
    /// instead of its Ironwood one.
    ///
    /// The node sets this when `mempool.reject_shielded_pools` lists Ironwood.
    pub fn with_ironwood_rewards_disabled(mut self) -> Self {
        self.gbt.disable_ironwood_rewards();
        self
    }

    /// Sets the services reported by `getnetworkinfo`, which must be the services this node sends
    /// in its legacy P2P handshake.
    ///
    /// When unset, `getnetworkinfo` reports [`PeerServices::NODE_NETWORK`].
    pub fn with_local_services(mut self, local_services: PeerServices) -> Self {
        self.local_services = local_services;
        self
    }

    /// Sets where `getminermeshinfo` reads the miner mesh state.
    ///
    /// When unset, it reports no counts and no v2 networking.
    pub fn with_miner_mesh(mut self, miner_mesh: MinerMeshSources) -> Self {
        self.miner_mesh = miner_mesh;
        self
    }

    /// Sets the end-of-support height reported by `getdeprecationinfo`.
    ///
    /// When unset, or set to `None`, the RPC omits `end_of_service`.
    pub fn with_end_of_support_height(mut self, end_of_support_height: Option<Height>) -> Self {
        self.end_of_support_height = end_of_support_height;
        self
    }

    /// Sets the shielded pool freezes, which default to the built-in freeze heights of the
    /// network.
    ///
    /// `getblockchaininfo` reports them, and block templates have no component in a frozen pool.
    /// Call this before spawning the block template updater.
    pub fn with_shielded_pool_freezes(
        mut self,
        shielded_pool_freezes: ShieldedPoolFreezes,
    ) -> Self {
        self.shielded_pool_freezes = shielded_pool_freezes;
        self.gbt.set_shielded_pool_freezes(shielded_pool_freezes);
        self
    }

    /// Selects the method set and OpenRPC schema exposed by this instance.
    pub(crate) fn with_rpc_surface(mut self, rpc_surface: RpcSurface) -> Self {
        self.rpc_surface = rpc_surface;
        self
    }
}

#[async_trait]
impl<Mempool, State, ReadState, Tip, AddressBook, BlockVerifierRouter, SyncStatus> RpcServer
    for RpcImpl<Mempool, State, ReadState, Tip, AddressBook, BlockVerifierRouter, SyncStatus>
where
    Mempool: MempoolService,
    State: StateService,
    ReadState: ReadStateService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
    AddressBook: AddressBookPeers + Clone + Send + Sync + 'static,
    BlockVerifierRouter: BlockVerifierService,
    SyncStatus: ChainSyncStatus + Clone + Send + Sync + 'static,
{
    async fn get_info(&self) -> Result<GetInfoResponse> {
        let version = GetInfoResponse::version_from_string(&self.build_version)
            .expect("invalid version string");

        let connections = self.address_book.recently_live_peers(Utc::now()).len();

        let last_error_recorded = self.last_warn_error_log_rx.borrow().clone();
        let (last_error_log, _level, last_error_log_time) = last_error_recorded.unwrap_or((
            GetInfoResponse::default().errors,
            tracing::Level::INFO,
            Utc::now(),
        ));

        let tip_height = self
            .latest_chain_tip
            .best_tip_height()
            .unwrap_or(Height::MIN);
        let testnet = self.network.is_a_test_network();

        // This field is behind the `ENABLE_WALLET` feature flag in zcashd:
        // https://github.com/zcash/zcash/blob/v6.1.0/src/rpc/misc.cpp#L113
        // However it is not documented as optional:
        // https://github.com/zcash/zcash/blob/v6.1.0/src/rpc/misc.cpp#L70
        // For compatibility, we keep the field in the response, but always return 0.
        let pay_tx_fee = 0.0;

        let relay_fee = zakura_chain::transaction::zip317::MIN_MEMPOOL_TX_FEE_RATE as f64
            / (zakura_chain::amount::COIN as f64);
        let difficulty = chain_tip_difficulty(self.network.clone(), self.read_state.clone(), true)
            .await
            .expect("should always be Ok when `should_use_default` is true");

        let response = GetInfoResponse {
            version,
            build: self.build_version.clone(),
            subversion: self.user_agent.clone(),
            protocol_version: zakura_network::constants::CURRENT_NETWORK_PROTOCOL_VERSION.0,
            blocks: tip_height.0,
            connections,
            proxy: None,
            difficulty,
            testnet,
            pay_tx_fee,
            relay_fee,
            errors: last_error_log,
            errors_timestamp: last_error_log_time.timestamp(),
        };

        Ok(response)
    }

    async fn get_deprecation_info(&self) -> Result<GetDeprecationInfoResponse> {
        let end_of_service = self
            .end_of_support_height
            // End of support is only enforced on Mainnet. Match zcashd by
            // omitting `end_of_service` on other networks.
            .filter(|_| self.network == Network::Mainnet)
            .map(|end_of_support_height| {
                // If the tip is unavailable, use the latest checkpoint so the
                // estimate remains useful during startup.
                let tip_height = self
                    .latest_chain_tip
                    .best_tip_height()
                    .unwrap_or_else(|| self.network.checkpoint_list().max_height());
                let remaining_seconds = target_seconds_between_heights(
                    &self.network,
                    tip_height,
                    end_of_support_height,
                );
                let estimated_time = Utc::now()
                    .timestamp()
                    .saturating_add(remaining_seconds)
                    .saturating_sub(END_OF_SERVICE_ESTIMATE_SAFETY_MARGIN)
                    .max(0);

                EndOfService {
                    block_height: end_of_support_height.0,
                    estimated_time,
                }
            });

        Ok(GetDeprecationInfoResponse { end_of_service })
    }

    #[allow(clippy::unwrap_in_result)]
    async fn get_blockchain_info(&self) -> Result<GetBlockchainInfoResponse> {
        let debug_force_finished_sync = self.debug_force_finished_sync;
        let network = &self.network;

        let (
            usage_info_rsp,
            pruning_info_rsp,
            tip_pool_values_rsp,
            header_chain_snapshot_rsp,
            chain_tip_difficulty,
        ) = {
            use zakura_state::ReadRequest::*;
            let state_call = |request| self.read_state.clone().oneshot(request);
            tokio::join!(
                state_call(UsageInfo),
                state_call(PruningInfo),
                state_call(TipPoolValues),
                state_call(HeaderChainSnapshot),
                chain_tip_difficulty(network.clone(), self.read_state.clone(), true)
            )
        };

        let (
            size_on_disk,
            is_pruned,
            prune_height,
            (tip_height, tip_hash),
            value_balance,
            nsm_value_balance_zat,
            difficulty,
        ) = {
            use zakura_state::ReadResponse::*;

            let UsageInfo(size_on_disk) = usage_info_rsp.map_misc_error()? else {
                unreachable!("unmatched response to a UsageInfo request")
            };

            let PruningInfo {
                pruned: is_pruned,
                prune_height,
            } = pruning_info_rsp.map_misc_error()?
            else {
                unreachable!("unmatched response to a PruningInfo request")
            };

            // TipPoolValues soft-fails to genesis + a synthetic zero ValueBalance. The NSM
            // counter is optional and distinguishes "not reported" from a legitimate zero, so
            // only populate it when the query succeeded.
            let (tip, value_balance, nsm_value_balance_zat) = match tip_pool_values_rsp {
                Ok(TipPoolValues {
                    tip_height,
                    tip_hash,
                    value_balance,
                }) => (
                    (tip_height, tip_hash),
                    value_balance,
                    Some(value_balance.nsm_value_balance_amount()),
                ),
                Ok(_) => unreachable!("unmatched response to a TipPoolValues request"),
                Err(_) => (
                    (Height::MIN, network.genesis_hash()),
                    Default::default(),
                    None,
                ),
            };

            let difficulty = chain_tip_difficulty
                .expect("should always be Ok when `should_use_default` is true");

            (
                size_on_disk,
                is_pruned,
                prune_height,
                tip,
                value_balance,
                nsm_value_balance_zat,
                difficulty,
            )
        };

        let now = Utc::now();
        let header_chain_snapshot = match header_chain_snapshot_rsp.map_misc_error()? {
            ReadResponse::HeaderChainSnapshot(snapshot) => snapshot,
            _ => unreachable!("unmatched response to a HeaderChainSnapshot request"),
        };
        let header_chain = header_chain_snapshot
            .clone()
            .map(|snapshot| HeaderChainInfo::from_snapshot(snapshot, now));
        let header_height = header_chain_snapshot
            .as_ref()
            .map_or(tip_height, |snapshot| snapshot.frontiers.header_best.height);
        let (estimated_height, verification_progress) = self
            .latest_chain_tip
            .best_tip_height_and_block_time()
            .map(|(tip_height, tip_block_time)| {
                let height =
                    NetworkChainTipHeightEstimator::new(tip_block_time, tip_height, network)
                        .estimate_height_at(now);

                // If we're testing the mempool, force the estimated height to be the actual tip height, otherwise,
                // check if the estimated height is below Zebra's latest tip height, or if the latest tip's block time is
                // later than the current time on the local clock.
                let height =
                    if tip_block_time > now || height < tip_height || debug_force_finished_sync {
                        tip_height
                    } else {
                        height
                    };

                (height, f64::from(tip_height.0) / f64::from(height.0))
            })
            // TODO: Add a `genesis_block_time()` method on `Network` to use here.
            .unwrap_or((Height::MIN, 0.0));

        let verification_progress = if network.is_regtest() {
            1.0
        } else {
            verification_progress
        };

        // `upgrades` object
        //
        // Get the network upgrades in height order, like `zcashd`.
        let mut upgrades = IndexMap::new();
        for (activation_height, network_upgrade) in network.full_activation_list() {
            // Zebra defines network upgrades based on incompatible consensus rule changes,
            // but zcashd defines them based on ZIPs.
            //
            // All the network upgrades with a consensus branch ID are the same in Zebra and zcashd.
            if let Some(branch_id) = network_upgrade.branch_id() {
                // zcashd's RPC seems to ignore Disabled network upgrades, so Zebra does too.
                let status = if tip_height >= activation_height {
                    NetworkUpgradeStatus::Active
                } else {
                    NetworkUpgradeStatus::Pending
                };

                let upgrade = NetworkUpgradeInfo {
                    name: network_upgrade,
                    activation_height,
                    status,
                };
                upgrades.insert(ConsensusBranchIdHex(branch_id), upgrade);
            }
        }

        // `consensus` object
        let next_block_height =
            (tip_height + 1).expect("valid chain tips are a lot less than Height::MAX");
        let consensus = TipConsensusBranch {
            chain_tip: ConsensusBranchIdHex(
                NetworkUpgrade::current(network, tip_height)
                    .branch_id()
                    .unwrap_or(ConsensusBranchId::RPC_MISSING_ID),
            ),
            next_block: ConsensusBranchIdHex(
                NetworkUpgrade::current(network, next_block_height)
                    .branch_id()
                    .unwrap_or(ConsensusBranchId::RPC_MISSING_ID),
            ),
        };

        let response = GetBlockchainInfoResponse {
            chain: network.bip70_network_name(),
            blocks: tip_height,
            best_block_hash: tip_hash,
            estimated_height,
            chain_supply: GetBlockchainInfoBalance::chain_supply(value_balance),
            value_pools: GetBlockchainInfoBalance::value_pools(value_balance, None),
            nsm_value_balance: nsm_value_balance_zat
                .and_then(|balance| balance.constrain().ok())
                .map(|balance| GetBlockchainInfoBalance::nsm(network, tip_height, balance, None)),
            nsm_value_balance_zat,
            upgrades,
            consensus,
            headers: header_height,
            difficulty,
            verification_progress,
            // TODO: store work in the finalized state for each height (#7109)
            chain_work: 0,
            pruned: is_pruned,
            prune_height,
            size_on_disk,
            // TODO: Investigate whether this needs to be implemented (it's sprout-only in zcashd)
            commitments: 0,
            header_chain,
            shielded_pool_freezes: self.shielded_pool_freezes.iter().collect(),
        };

        Ok(response)
    }

    async fn get_address_balance(
        &self,
        address_strings: GetAddressBalanceRequest,
    ) -> Result<GetAddressBalanceResponse> {
        let ValidAddresses { transparent, pq } = address_strings.valid_addresses(&self.network)?;

        let mut requests = Vec::new();
        if ValidAddresses::reads_transparent(&transparent, &pq) {
            requests.push(ReadRequest::AddressBalance(transparent));
        }
        if !pq.is_empty() {
            requests.push(ReadRequest::PqKeyBalance(pq));
        }

        // Any state error, including indexes this node does not maintain, fails the call, so
        // a wallet never reads a zero balance as "no funds".
        let mut total = GetAddressBalanceResponse::default();
        for response in call_at_one_tip(&self.read_state, requests).await? {
            match response {
                ReadResponse::AddressBalance { balance, received }
                | ReadResponse::PqKeyBalance { balance, received } => {
                    // Each balance is at most the money supply, so the sum fits.
                    total.balance += u64::from(balance);
                    total.received = total.received.saturating_add(received);
                }
                _ => unreachable!("Unexpected response from state service: {response:?}"),
            }
        }

        Ok(total)
    }

    // TODO: use HexData to handle the transaction data argument.
    async fn send_raw_transaction(
        &self,
        raw_transaction_hex: String,
        _allow_high_fees: Option<bool>,
    ) -> Result<SendRawTransactionResponse> {
        let mempool = self.mempool.clone();
        let queue_sender = self.queue_sender.clone();

        // Reference for the legacy error code:
        // <https://github.com/zcash/zcash/blob/99ad6fdc3a549ab510422820eea5e5ce9f60a5fd/src/rpc/rawtransaction.cpp#L1259-L1260>
        let raw_transaction_bytes = hex_data::decode(raw_transaction_hex.as_bytes())
            .map_error(server::error::LegacyCode::Deserialization)?;
        let mut raw_transaction_reader = raw_transaction_bytes.as_slice();
        let raw_transaction = Transaction::zcash_deserialize_bounded(&mut raw_transaction_reader)
            .map_error(server::error::LegacyCode::Deserialization)?;
        // The submitted bytes must hold exactly one transaction.
        raw_transaction_reader
            .is_empty()
            .then_some(())
            .ok_or_error(
                server::error::LegacyCode::Deserialization,
                "unexpected bytes after the transaction",
            )?;

        let transaction_hash = raw_transaction.hash();

        // Bound all lookups, including a parent moving from the pool to the chain.
        let inputs = match tokio::time::timeout(
            SPENT_LOOKUP_TIMEOUT,
            check_inputs(&mempool, &self.read_state, &raw_transaction),
        )
        .await
        {
            Ok(Ok(inputs)) => inputs,
            Ok(Err(error)) => {
                tracing::debug!(?error, "could not look up a sent transaction's inputs");
                Inputs::Inconclusive
            }
            Err(_) => {
                tracing::debug!("spent input check timed out");
                Inputs::Inconclusive
            }
        };

        // An inconclusive lookup can hide a missing parent. Keep the normal
        // verification time, but only retry the payment after acceptance.
        let tx = UnminedTx::from(raw_transaction);
        let (transaction_parameter, deferred_retry) = match inputs {
            Inputs::Spent => {
                return Err("transaction not accepted: a transparent input is already spent in the best chain, or its output never existed")
                    .map_error(server::error::LegacyCode::Verify);
            }
            Inputs::MissingParent => (mempool::Gossip::RpcMissingParent(tx.clone()), Some(tx)),
            Inputs::Inconclusive => (mempool::Gossip::Tx(tx.clone()), Some(tx)),
            Inputs::Normal => {
                let _ = queue_sender.send(tx.clone());
                (mempool::Gossip::Tx(tx), None)
            }
        };
        let request = mempool::Request::Queue(vec![transaction_parameter]);

        let response = call_service(mempool, request).await?;

        let mut queue_results = match response {
            mempool::Response::Queued(results) => results,
            _ => unreachable!("incorrect response variant from mempool service"),
        };

        assert_eq!(
            queue_results.len(),
            1,
            "mempool service returned more results than expected"
        );

        let queue_result = queue_results
            .pop()
            .expect("there should be exactly one item in Vec")
            .inspect_err(|err| tracing::debug!("sent transaction to mempool: {:?}", &err))
            .map_misc_error()?
            .await
            .map_misc_error()?;

        if let (Ok(()), Some(tx)) = (&queue_result, deferred_retry) {
            let _ = queue_sender.send(tx);
        }
        tracing::debug!("sent transaction to mempool: {:?}", &queue_result);

        queue_result
            .map(|_| SendRawTransactionResponse(transaction_hash))
            // Reference for the legacy error code:
            // <https://github.com/zcash/zcash/blob/99ad6fdc3a549ab510422820eea5e5ce9f60a5fd/src/rpc/rawtransaction.cpp#L1290-L1301>
            // Note that this error code might not exactly match the one returned by zcashd
            // since zcashd's error code selection logic is more granular. We'd need to
            // propagate the error coming from the verifier to be able to return more specific
            // error codes.
            .map_error(server::error::LegacyCode::Verify)
    }

    // # Performance
    //
    // `lightwalletd` calls this RPC with verosity 1 for its initial sync of 2 million blocks, the
    // performance of this RPC with verbosity 1 significantly affects `lightwalletd`s sync time.
    async fn get_block(
        &self,
        hash_or_height: String,
        verbosity: Option<u8>,
    ) -> Result<GetBlockResponse> {
        let verbosity = verbosity.unwrap_or(1);
        let network = self.network.clone();
        let original_hash_or_height = hash_or_height.clone();

        // If verbosity requires a call to `get_block_header`, resolve it here
        let get_block_header_future = if matches!(verbosity, 1 | 2) {
            Some(self.get_block_header(original_hash_or_height.clone(), Some(true)))
        } else {
            None
        };

        let hash_or_height =
            HashOrHeight::new(&hash_or_height, self.latest_chain_tip.best_tip_height())
                // Reference for the legacy error code:
                // <https://github.com/zcash/zcash/blob/99ad6fdc3a549ab510422820eea5e5ce9f60a5fd/src/rpc/blockchain.cpp#L629>
                .map_error(server::error::LegacyCode::InvalidParameter)?;

        if verbosity == 0 {
            let request = zakura_state::ReadRequest::RawBlock(hash_or_height);
            let response = call_service(self.read_state.clone(), request).await?;

            match response {
                zakura_state::ReadResponse::RawBlock(Some(block)) => {
                    Ok(GetBlockResponse::Raw(block.to_vec().into()))
                }
                zakura_state::ReadResponse::RawBlock(None) => {
                    Err("Block not found").map_error(server::error::LegacyCode::InvalidParameter)
                }
                _ => unreachable!("unmatched response to a block request"),
            }
        } else if let Some(get_block_header_future) = get_block_header_future {
            let get_block_header_result: Result<GetBlockHeaderResponse> =
                get_block_header_future.await;

            let GetBlockHeaderResponse::Object(block_header) = get_block_header_result? else {
                panic!("must return Object")
            };

            let BlockHeaderObject {
                hash,
                confirmations,
                height,
                version,
                merkle_root,
                block_commitments,
                final_sapling_root,
                sapling_tree_size,
                time,
                nonce,
                solution,
                bits,
                difficulty,
                previous_block_hash,
                next_block_hash,
            } = *block_header;

            // # Concurrency
            //
            // We look up by block hash so the hash, transaction IDs, and confirmations
            // are consistent.
            let hash_or_height = hash.into();
            let transactions_request = match verbosity {
                1 => zakura_state::ReadRequest::TransactionIdsForBlock(hash_or_height),
                2 => zakura_state::ReadRequest::BlockAndSize(hash_or_height),
                _other => panic!("get_block_header_fut should be none"),
            };

            let mut requests = vec![
                // Get transaction IDs from the transaction index by block hash
                //
                // # Concurrency
                //
                // A block's transaction IDs are never modified, so all possible responses are
                // valid. Clients that query block heights must be able to handle chain forks,
                // including getting transaction IDs from any chain fork.
                transactions_request,
                // Orchard trees
                zakura_state::ReadRequest::OrchardTree(hash_or_height),
            ];

            let nu6_3_active =
                network.is_nu_active(consensus::NetworkUpgrade::Nu6_3, height.into());

            if nu6_3_active {
                // Ironwood trees
                requests.push(zakura_state::ReadRequest::IronwoodTree(hash_or_height));
            }

            requests.extend([
                // Block info
                zakura_state::ReadRequest::BlockInfo(previous_block_hash.into()),
                zakura_state::ReadRequest::BlockInfo(hash_or_height),
            ]);

            let mut futs = FuturesOrdered::new();

            for request in requests {
                futs.push_back(call_service(self.read_state.clone(), request));
            }

            let tx_ids_response = futs.next().await.expect("`futs` should not be empty");
            let (tx, size): (Vec<_>, Option<usize>) = match tx_ids_response? {
                zakura_state::ReadResponse::TransactionIdsForBlock(tx_ids) => (
                    tx_ids
                        .ok_or_misc_error("block not found")?
                        .iter()
                        .map(|tx_id| GetBlockTransaction::Hash(*tx_id))
                        .collect(),
                    None,
                ),
                zakura_state::ReadResponse::BlockAndSize(block_and_size) => {
                    let (block, size) = block_and_size.ok_or_misc_error("Block not found")?;
                    let block_time = block.header().time;
                    let transactions = block
                        .view()
                        .transactions()
                        .map(|tx| {
                            GetBlockTransaction::Object(Box::new(
                                TransactionObject::from_transaction(
                                    tx,
                                    Some(height),
                                    Some(confirmations),
                                    &network,
                                    Some(block_time),
                                    Some(hash),
                                    Some(true),
                                    tx.hash(),
                                ),
                            ))
                        })
                        .collect();
                    (transactions, Some(size))
                }
                _ => unreachable!("unmatched response to a transaction_ids_for_block request"),
            };

            let orchard_tree_response = futs.next().await.expect("`futs` should not be empty");
            let zakura_state::ReadResponse::OrchardTree(orchard_tree) = orchard_tree_response?
            else {
                unreachable!("unmatched response to a OrchardTree request");
            };

            let nu5_activation = NetworkUpgrade::Nu5.activation_height(&network);

            // This could be `None` if there's a chain reorg between state queries.
            let orchard_tree = orchard_tree.ok_or_misc_error("missing Orchard tree")?;

            let final_orchard_root = match nu5_activation {
                Some(activation_height) if height >= activation_height => {
                    Some(orchard_tree.root().into())
                }
                _other => None,
            };

            let sapling = SaplingTrees {
                size: sapling_tree_size,
            };

            let orchard_tree_size = orchard_tree.count();
            let orchard = OrchardTrees {
                size: orchard_tree_size,
            };

            let ironwood = if nu6_3_active {
                let ironwood_tree_response = futs.next().await.expect("`futs` should not be empty");
                let zakura_state::ReadResponse::IronwoodTree(ironwood_tree) =
                    ironwood_tree_response?
                else {
                    unreachable!("unmatched response to an IronwoodTree request");
                };

                // This could be `None` if there's a chain reorg between state queries.
                let ironwood_tree = ironwood_tree.ok_or_misc_error("missing Ironwood tree")?;
                Some(IronwoodTrees {
                    size: ironwood_tree.count(),
                })
            } else {
                None
            };

            let trees = GetBlockTrees {
                sapling,
                orchard,
                ironwood,
            };

            let block_info_response = futs.next().await.expect("`futs` should not be empty");
            let zakura_state::ReadResponse::BlockInfo(prev_block_info) = block_info_response?
            else {
                unreachable!("unmatched response to a BlockInfo request");
            };
            let block_info_response = futs.next().await.expect("`futs` should not be empty");
            let zakura_state::ReadResponse::BlockInfo(block_info) = block_info_response? else {
                unreachable!("unmatched response to a BlockInfo request");
            };

            // The parent's balances can be missing if it left the non-finalized state between
            // the two reads. Then the change is unknown, except before genesis, where it is zero.
            let delta = block_info.as_ref().and_then(|d| {
                let value_pools = d.value_pools().constrain::<NegativeAllowed>().ok()?;
                let prev_value_pools = match prev_block_info {
                    Some(prev) => prev.value_pools().constrain::<NegativeAllowed>().ok()?,
                    None if previous_block_hash == GENESIS_PREVIOUS_BLOCK_HASH => {
                        ValueBalance::<NegativeAllowed>::zero()
                    }
                    None => return None,
                };
                (value_pools - prev_value_pools).ok()
            });
            let size = size.or(block_info.as_ref().map(|d| d.size() as usize));
            let nsm_value_balance = block_info.as_ref().and_then(|d| {
                let balance = d
                    .value_pools()
                    .nsm_value_balance_amount()
                    .constrain()
                    .ok()?;
                let change = delta.map(|delta| delta.nsm_value_balance_amount());
                Some(GetBlockchainInfoBalance::nsm(
                    &network, height, balance, change,
                ))
            });

            Ok(GetBlockResponse::Object(Box::new(BlockObject {
                hash,
                confirmations,
                height: Some(height),
                version: Some(version),
                merkle_root: Some(merkle_root),
                time: Some(time),
                nonce: Some(nonce),
                solution: Some(solution),
                bits: Some(bits),
                difficulty: Some(difficulty),
                n_tx: tx.len(),
                tx,
                trees,
                chain_supply: block_info
                    .as_ref()
                    .map(|d| GetBlockchainInfoBalance::chain_supply(*d.value_pools())),
                nsm_value_balance,
                value_pools: block_info
                    .map(|d| GetBlockchainInfoBalance::value_pools(*d.value_pools(), delta)),
                size: size.map(|size| size as i64),
                block_commitments: Some(block_commitments),
                final_sapling_root: Some(final_sapling_root),
                final_orchard_root,
                previous_block_hash: Some(previous_block_hash),
                next_block_hash,
            })))
        } else {
            Err("invalid verbosity value").map_error(server::error::LegacyCode::InvalidParameter)
        }
    }

    async fn get_block_header(
        &self,
        hash_or_height: String,
        verbose: Option<bool>,
    ) -> Result<GetBlockHeaderResponse> {
        let verbose = verbose.unwrap_or(true);
        let network = self.network.clone();

        let hash_or_height =
            HashOrHeight::new(&hash_or_height, self.latest_chain_tip.best_tip_height())
                // Reference for the legacy error code:
                // <https://github.com/zcash/zcash/blob/99ad6fdc3a549ab510422820eea5e5ce9f60a5fd/src/rpc/blockchain.cpp#L629>
                .map_error(server::error::LegacyCode::InvalidParameter)?;
        let response = match self
            .read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::BlockHeader(hash_or_height))
            .await
        {
            Ok(response) => response,
            Err(error) if is_read_capacity_refusal(&*error) => {
                // A capacity refusal says nothing about the block, so the caller can retry.
                return Err(ErrorObject::new(
                    server::error::LegacyCode::OutOfMemory,
                    "state read capacity is temporarily exhausted, retry later",
                ));
            }
            Err(error) if error.is::<zakura_state::BlockHeaderNotFound>() => {
                return Err("block height not in best chain").map_error(
                    // ## Compatibility with `zcashd`.
                    //
                    // Since this function is reused by getblock(), we return the errors
                    // expected by it (they differ whether a hash or a height was passed).
                    if hash_or_height.hash().is_some() {
                        server::error::LegacyCode::InvalidAddressOrKey
                    } else {
                        server::error::LegacyCode::InvalidParameter
                    },
                );
            }
            Err(error) => return Err(error).map_misc_error(),
        };
        let zakura_state::ReadResponse::BlockHeader {
            header,
            hash,
            height,
            next_block_hash,
        } = response
        else {
            panic!("unexpected response to BlockHeader request")
        };

        let response = if !verbose {
            GetBlockHeaderResponse::Raw(HexData(header.zcash_serialize_to_vec().map_misc_error()?))
        } else {
            let zakura_state::ReadResponse::SaplingTree(sapling_tree) = call_service(
                self.read_state.clone(),
                // Use the resolved hash so a reorg cannot combine this header
                // with the Sapling tree from a different block at the same
                // height.
                zakura_state::ReadRequest::SaplingTree(hash.into()),
            )
            .await?
            else {
                panic!("unexpected response to SaplingTree request")
            };

            // This could be `None` if there's a chain reorg between state queries.
            let sapling_tree = sapling_tree.ok_or_misc_error("missing Sapling tree")?;

            let zakura_state::ReadResponse::Depth(depth) = call_service(
                self.read_state.clone(),
                zakura_state::ReadRequest::Depth(hash),
            )
            .await?
            else {
                panic!("unexpected response to SaplingTree request")
            };

            // From <https://zcash.github.io/rpc/getblock.html>
            // TODO: Deduplicate const definition, consider refactoring this to avoid duplicate logic
            const NOT_IN_BEST_CHAIN_CONFIRMATIONS: i64 = -1;

            // Confirmations are one more than the depth.
            // Depth is limited by height, so it will never overflow an i64.
            let confirmations = depth
                .map(|depth| i64::from(depth) + 1)
                .unwrap_or(NOT_IN_BEST_CHAIN_CONFIRMATIONS);

            let mut nonce = *header.nonce;
            nonce.reverse();

            let sapling_activation = NetworkUpgrade::Sapling.activation_height(&network);
            let sapling_tree_size = sapling_tree.count();
            let final_sapling_root: [u8; 32] =
                if sapling_activation.is_some() && height >= sapling_activation.unwrap() {
                    let mut root: [u8; 32] = sapling_tree.root().into();
                    root.reverse();
                    root
                } else {
                    [0; 32]
                };

            let difficulty = header.difficulty_threshold.relative_to_network(&network);

            let block_commitments = match header.commitment(&network, height).expect(
                "Unexpected failure while parsing the blockcommitments field in get_block_header",
            ) {
                Commitment::PreSaplingReserved(bytes) => bytes,
                Commitment::FinalSaplingRoot(_) => final_sapling_root,
                Commitment::ChainHistoryActivationReserved => [0; 32],
                Commitment::ChainHistoryRoot(root) => root.bytes_in_display_order(),
                Commitment::ChainHistoryBlockTxAuthCommitment(hash) => {
                    hash.bytes_in_display_order()
                }
            };

            let block_header = BlockHeaderObject {
                hash,
                confirmations,
                height,
                version: header.version,
                merkle_root: header.merkle_root,
                block_commitments,
                final_sapling_root,
                sapling_tree_size,
                time: header.time.timestamp(),
                nonce,
                solution: header.solution,
                bits: header.difficulty_threshold,
                difficulty,
                previous_block_hash: header.previous_block_hash,
                next_block_hash,
            };

            GetBlockHeaderResponse::Object(Box::new(block_header))
        };

        Ok(response)
    }

    fn get_best_block_hash(&self) -> Result<GetBlockHashResponse> {
        self.latest_chain_tip
            .best_tip_hash()
            .map(GetBlockHashResponse)
            .ok_or_misc_error("No blocks in state")
    }

    fn get_best_block_height_and_hash(&self) -> Result<GetBlockHeightAndHashResponse> {
        self.latest_chain_tip
            .best_tip_height_and_hash()
            .map(|(height, hash)| GetBlockHeightAndHashResponse { height, hash })
            .ok_or_misc_error("No blocks in state")
    }

    async fn get_chain_tips(&self) -> Result<GetChainTipsResponse> {
        let response: zakura_state::ReadResponse = call_service(
            self.read_state.clone(),
            zakura_state::ReadRequest::ChainTips,
        )
        .await?;

        let zakura_state::ReadResponse::ChainTips(tips) = response else {
            unreachable!("unmatched response to a ChainTips request")
        };

        Ok(tips.into_iter().map(chain_tips::ChainTip::from).collect())
    }

    async fn get_mempool_info(&self) -> Result<GetMempoolInfoResponse> {
        let response = call_service(self.mempool.clone(), mempool::Request::QueueStats).await?;

        if let mempool::Response::QueueStats {
            size,
            bytes,
            usage,
            fully_notified,
        } = response
        {
            Ok(GetMempoolInfoResponse {
                size,
                bytes,
                usage,
                fully_notified,
            })
        } else {
            unreachable!("unexpected response to QueueStats request")
        }
    }

    async fn get_raw_mempool(&self, verbose: Option<bool>) -> Result<GetRawMempoolResponse> {
        #[allow(unused)]
        let verbose = verbose.unwrap_or(false);

        use zakura_chain::block::MAX_BLOCK_BYTES;

        let request = if verbose {
            mempool::Request::FullTransactions
        } else {
            mempool::Request::TransactionIds
        };

        // `zcashd` doesn't check if it is synced to the tip here, so we don't either.
        let response = call_service(self.mempool.clone(), request).await?;

        match response {
            mempool::Response::FullTransactions {
                mut transactions,
                transaction_dependencies,
                last_seen_tip_hash: _,
            } => {
                if verbose {
                    let transactions_by_id = transactions
                        .iter()
                        .map(|unmined_tx| (unmined_tx.transaction.id().mined_id(), &**unmined_tx))
                        .collect::<HashMap<_, _>>();
                    let map = transactions
                        .iter()
                        .map(|unmined_tx| {
                            (
                                unmined_tx.transaction.id().mined_id().encode_hex(),
                                get_raw_mempool::MempoolObject::from_verified_unmined_tx(
                                    unmined_tx,
                                    &transactions_by_id,
                                    &transaction_dependencies,
                                ),
                            )
                        })
                        .collect::<HashMap<_, _>>();
                    Ok(GetRawMempoolResponse::Verbose(map))
                } else {
                    // Sort transactions in descending order by fee/size, using
                    // hash in serialized byte order as a tie-breaker. Note that
                    // this is only done in not verbose because in verbose mode
                    // a dictionary is returned, where order does not matter.
                    transactions.sort_by_cached_key(|tx| {
                        // zcashd uses modified fee here but Zebra doesn't currently
                        // support prioritizing transactions
                        cmp::Reverse((
                            i64::from(tx.miner_fee) as u128 * MAX_BLOCK_BYTES as u128
                                / tx.transaction.size() as u128,
                            // transaction hashes are compared in their serialized byte-order.
                            tx.transaction.id().mined_id(),
                        ))
                    });
                    let tx_ids: Vec<String> = transactions
                        .iter()
                        .map(|unmined_tx| unmined_tx.transaction.id().mined_id().encode_hex())
                        .collect();

                    Ok(GetRawMempoolResponse::TxIds(tx_ids))
                }
            }

            mempool::Response::TransactionIds(unmined_transaction_ids) => {
                let mut tx_ids: Vec<String> = unmined_transaction_ids
                    .iter()
                    .map(|id| id.mined_id().encode_hex())
                    .collect();

                // Sort returned transaction IDs in numeric/string order.
                tx_ids.sort_unstable();

                Ok(GetRawMempoolResponse::TxIds(tx_ids))
            }

            _ => unreachable!("unmatched response to a transactionids request"),
        }
    }

    async fn get_raw_transaction(
        &self,
        txid: String,
        verbose: Option<u8>,
        block_hash: Option<String>,
    ) -> Result<GetRawTransactionResponse> {
        let verbose = verbose.unwrap_or(0) != 0;

        // Reference for the legacy error code:
        // <https://github.com/zcash/zcash/blob/99ad6fdc3a549ab510422820eea5e5ce9f60a5fd/src/rpc/rawtransaction.cpp#L544>
        let txid = transaction::Hash::from_hex(txid)
            .map_error(server::error::LegacyCode::InvalidAddressOrKey)?;

        // Check the mempool first.
        if block_hash.is_none() {
            match call_service(
                self.mempool.clone(),
                mempool::Request::TransactionsByMinedId([txid].into()),
            )
            .await?
            {
                mempool::Response::Transactions(txns) => {
                    if let Some(tx) = txns.first() {
                        return Ok(if verbose {
                            GetRawTransactionResponse::Object(Box::new(
                                TransactionObject::from_transaction(
                                    tx.transaction().clone(),
                                    None,
                                    None,
                                    &self.network,
                                    None,
                                    None,
                                    Some(false),
                                    txid,
                                ),
                            ))
                        } else {
                            let hex = tx.transaction().clone().into();
                            GetRawTransactionResponse::Raw(hex)
                        });
                    }
                }

                _ => unreachable!("unmatched response to a `TransactionsByMinedId` request"),
            };
        }

        let caller_block_context = if let Some(block_hash) = block_hash {
            let block_hash = block::Hash::from_hex(block_hash)
                .map_error(server::error::LegacyCode::InvalidAddressOrKey)?;
            match call_service(
                self.read_state.clone(),
                zakura_state::ReadRequest::AnyChainTransactionIdsForBlock(block_hash.into()),
            )
            .await?
            {
                zakura_state::ReadResponse::AnyChainTransactionIdsForBlock(tx_ids) => {
                    let (ids, in_best_chain) = tx_ids.ok_or_error(
                        server::error::LegacyCode::InvalidAddressOrKey,
                        "block not found",
                    )?;

                    ids.iter().find(|id| **id == txid).ok_or_error(
                        server::error::LegacyCode::InvalidAddressOrKey,
                        "txid not found",
                    )?;

                    Some((block_hash, in_best_chain))
                }
                _ => {
                    unreachable!("unmatched response to a `AnyChainTransactionIdsForBlock` request")
                }
            }
        } else {
            None
        };

        // Serve raw transactions from the state's stored bytes, without decoding them.
        if !verbose {
            return match call_service(
                self.read_state.clone(),
                zakura_state::ReadRequest::AnyChainRawTransaction(txid),
            )
            .await?
            {
                zakura_state::ReadResponse::RawTransaction(Some(tx)) => {
                    Ok(GetRawTransactionResponse::Raw(tx.to_vec().into()))
                }
                zakura_state::ReadResponse::RawTransaction(None) => {
                    Err("Transaction not found in mempool or best chain")
                        .map_error(server::error::LegacyCode::InvalidAddressOrKey)
                }
                _ => unreachable!("unmatched response to an `AnyChainRawTransaction` request"),
            };
        }

        // If the tx wasn't in the mempool, check the state.
        match call_service(
            self.read_state.clone(),
            zakura_state::ReadRequest::AnyChainTransaction(txid),
        )
        .await?
        {
            zakura_state::ReadResponse::AnyChainTransaction(Some((tx, raw))) => Ok(
                if let Some((caller_block_hash, in_best_chain)) = caller_block_context {
                    // Use the caller-provided block context to avoid TOCTOU races
                    // between the validation query and the transaction fetch.
                    let (raw_tx, height, confirmations, block_time) = match &tx {
                        AnyTx::Mined(mined) if in_best_chain => (
                            mined.tx.clone(),
                            Some(mined.height),
                            Some(mined.confirmations.into()),
                            Some(mined.block_time),
                        ),
                        _ => {
                            let raw_tx: TransactionHandle = tx.into();
                            (raw_tx, None, None, None)
                        }
                    };

                    GetRawTransactionResponse::Object(Box::new(
                        TransactionObject::from_serialized_transaction(
                            raw_tx,
                            raw.to_vec().into(),
                            height,
                            confirmations,
                            &self.network,
                            block_time,
                            Some(caller_block_hash),
                            Some(in_best_chain),
                            txid,
                        ),
                    ))
                } else {
                    match tx {
                        AnyTx::Mined(tx) => {
                            let block_hash = match call_service(
                                self.read_state.clone(),
                                zakura_state::ReadRequest::BestChainBlockHash(tx.height),
                            )
                            .await?
                            {
                                zakura_state::ReadResponse::BlockHash(block_hash) => block_hash,
                                _ => {
                                    unreachable!(
                                        "unmatched response to a `BestChainBlockHash` request"
                                    )
                                }
                            };

                            GetRawTransactionResponse::Object(Box::new(
                                TransactionObject::from_serialized_transaction(
                                    tx.tx.clone(),
                                    raw.to_vec().into(),
                                    Some(tx.height),
                                    Some(tx.confirmations.into()),
                                    &self.network,
                                    // TODO: Performance gain:
                                    // https://github.com/ZcashFoundation/zebra/pull/9458#discussion_r2059352752
                                    Some(tx.block_time),
                                    block_hash,
                                    Some(true),
                                    txid,
                                ),
                            ))
                        }
                        AnyTx::Side((tx, block_hash)) => GetRawTransactionResponse::Object(
                            Box::new(TransactionObject::from_serialized_transaction(
                                tx.clone(),
                                raw.to_vec().into(),
                                None,
                                None,
                                &self.network,
                                None,
                                Some(block_hash),
                                Some(false),
                                txid,
                            )),
                        ),
                    }
                },
            ),

            zakura_state::ReadResponse::AnyChainTransaction(None) => {
                Err("Transaction not found in mempool or best chain")
                    .map_error(server::error::LegacyCode::InvalidAddressOrKey)
            }

            _ => unreachable!("unmatched response to a `Transaction` read request"),
        }
    }

    async fn z_get_treestate(&self, hash_or_height: String) -> Result<GetTreestateResponse> {
        let mut read_state = self.read_state.clone();
        let network = self.network.clone();

        let hash_or_height =
            HashOrHeight::new(&hash_or_height, self.latest_chain_tip.best_tip_height())
                // Reference for the legacy error code:
                // <https://github.com/zcash/zcash/blob/99ad6fdc3a549ab510422820eea5e5ce9f60a5fd/src/rpc/blockchain.cpp#L629>
                .map_error(server::error::LegacyCode::InvalidParameter)?;

        // Get the header of the block that [`hash_or_height`] identifies from the state.
        //
        // # Concurrency
        //
        // For consistency, this lookup must be performed first, then all the other lookups must
        // be based on the hash.
        let response = match read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::BlockHeader(hash_or_height))
            .await
        {
            Ok(response) => response,
            Err(error) if error.is::<zakura_state::BlockHeaderNotFound>() => {
                // Reference for the legacy error code:
                // <https://github.com/zcash/zcash/blob/99ad6fdc3a549ab510422820eea5e5ce9f60a5fd/src/rpc/blockchain.cpp#L629>
                return Err("the requested block is not in the main chain")
                    .map_error(server::error::LegacyCode::InvalidParameter);
            }
            Err(error) => return Err(error).map_misc_error(),
        };
        let zakura_state::ReadResponse::BlockHeader {
            header,
            hash,
            height,
            ..
        } = response
        else {
            unreachable!("unmatched response to a block header request")
        };

        let time = u32::try_from(header.time.timestamp())
            .expect("Timestamps of valid blocks always fit into u32.");

        let sapling = if network.is_nu_active(consensus::NetworkUpgrade::Sapling, height.into()) {
            match call_service(
                &mut read_state,
                zakura_state::ReadRequest::SaplingTree(hash.into()),
            )
            .await?
            {
                zakura_state::ReadResponse::SaplingTree(tree) => {
                    tree.map(|t| (t.to_rpc_bytes(), t.root().bytes_in_display_order().to_vec()))
                }
                _ => unreachable!("unmatched response to a Sapling tree request"),
            }
        } else {
            None
        };
        let (sapling_tree, sapling_root) =
            sapling.map_or((None, None), |(tree, root)| (Some(tree), Some(root)));

        let orchard = if network.is_nu_active(consensus::NetworkUpgrade::Nu5, height.into()) {
            match call_service(
                &mut read_state,
                zakura_state::ReadRequest::OrchardTree(hash.into()),
            )
            .await?
            {
                zakura_state::ReadResponse::OrchardTree(tree) => {
                    tree.map(|t| (t.to_rpc_bytes(), t.root().bytes_in_display_order().to_vec()))
                }
                _ => unreachable!("unmatched response to an Orchard tree request"),
            }
        } else {
            None
        };
        let (orchard_tree, orchard_root) =
            orchard.map_or((None, None), |(tree, root)| (Some(tree), Some(root)));

        let ironwood = if network.is_nu_active(consensus::NetworkUpgrade::Nu6_3, height.into()) {
            match call_service(
                &mut read_state,
                zakura_state::ReadRequest::IronwoodTree(hash.into()),
            )
            .await?
            {
                zakura_state::ReadResponse::IronwoodTree(tree) => {
                    tree.map(|t| (t.to_rpc_bytes(), t.root().bytes_in_display_order().to_vec()))
                }
                _ => unreachable!("unmatched response to an Ironwood tree request"),
            }
        } else {
            None
        };

        let ironwood = ironwood.map_or_else(Treestate::default, |(tree, root)| {
            Treestate::new(trees::Commitments::new(Some(root), Some(tree)))
        });

        Ok(GetTreestateResponse::new(
            hash,
            height,
            time,
            // We can't currently return Sprout data because we don't store it for
            // old heights.
            None,
            Treestate::new(trees::Commitments::new(sapling_root, sapling_tree)),
            Treestate::new(trees::Commitments::new(orchard_root, orchard_tree)),
            ironwood,
        ))
    }

    async fn z_get_recovery_treestate(
        &self,
        hash_or_height: String,
    ) -> Result<GetRecoveryTreestateResponse> {
        let hash_or_height =
            HashOrHeight::new(&hash_or_height, self.latest_chain_tip.best_tip_height())
                .map_error(server::error::LegacyCode::InvalidParameter)?;

        let zakura_state::ReadResponse::RecoveryTreeState(trees) = call_service(
            self.read_state.clone(),
            zakura_state::ReadRequest::RecoveryTreeState(hash_or_height),
        )
        .await?
        else {
            unreachable!("unmatched response to a recovery tree request")
        };
        let trees = trees
            .ok_or("the requested block is not in the main chain")
            .map_error(server::error::LegacyCode::InvalidParameter)?;

        GetRecoveryTreestateResponse::from_state(&trees)
            .ok_or(
                "this node has no recovery tree at the requested block: turn on \
                 `state.recovery_trees`, or wait until the node has built the trees up to it. If a tree \
                 has stopped for good, the log of the node says so. A node that starts from a \
                 hardcoded tree never has trees for older blocks",
            )
            .map_misc_error()
    }

    async fn z_get_subtrees_by_index(
        &self,
        pool: String,
        start_index: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<GetSubtreesByIndexResponse> {
        let mut read_state = self.read_state.clone();

        const POOL_LIST: &[&str] = &["sapling", "orchard", "ironwood"];

        if pool == "sapling" {
            let request = zakura_state::ReadRequest::SaplingSubtrees { start_index, limit };
            let response = call_service(&mut read_state, request).await?;

            let subtrees = match response {
                zakura_state::ReadResponse::SaplingSubtrees(subtrees) => subtrees,
                _ => unreachable!("unmatched response to a subtrees request"),
            };

            let subtrees = subtrees
                .values()
                .map(|subtree| SubtreeRpcData {
                    root: subtree.root.to_bytes().encode_hex(),
                    end_height: subtree.end_height,
                })
                .collect();

            Ok(GetSubtreesByIndexResponse {
                pool,
                start_index,
                subtrees,
            })
        } else if pool == "orchard" {
            let request = zakura_state::ReadRequest::OrchardSubtrees { start_index, limit };
            let response = call_service(&mut read_state, request).await?;

            let subtrees = match response {
                zakura_state::ReadResponse::OrchardSubtrees(subtrees) => subtrees,
                _ => unreachable!("unmatched response to a subtrees request"),
            };

            let subtrees = subtrees
                .values()
                .map(|subtree| SubtreeRpcData {
                    root: subtree.root.encode_hex(),
                    end_height: subtree.end_height,
                })
                .collect();

            Ok(GetSubtreesByIndexResponse {
                pool,
                start_index,
                subtrees,
            })
        } else if pool == "ironwood" {
            let request = zakura_state::ReadRequest::IronwoodSubtrees { start_index, limit };
            let response = call_service(&mut read_state, request).await?;

            let subtrees = match response {
                zakura_state::ReadResponse::IronwoodSubtrees(subtrees) => subtrees,
                _ => unreachable!("unmatched response to a subtrees request"),
            };

            let subtrees = subtrees
                .values()
                .map(|subtree| SubtreeRpcData {
                    root: subtree.root.encode_hex(),
                    end_height: subtree.end_height,
                })
                .collect();

            Ok(GetSubtreesByIndexResponse {
                pool,
                start_index,
                subtrees,
            })
        } else {
            Err(ErrorObject::new(
                server::error::LegacyCode::Misc,
                format!("invalid pool name, must be one of: {POOL_LIST:?}").as_str(),
            ))
        }
    }

    async fn get_address_tx_ids(&self, request: GetAddressTxIdsRequest) -> Result<Vec<String>> {
        let read_state = self.read_state.clone();
        let latest_chain_tip = self.latest_chain_tip.clone();

        let height_range = build_height_range(
            request.start,
            request.end,
            best_chain_tip_height(&latest_chain_tip)?,
        )?;

        let ValidAddresses { transparent, pq } = request.valid_addresses(&self.network)?;

        let mut requests = Vec::new();
        if ValidAddresses::reads_transparent(&transparent, &pq) {
            requests.push(ReadRequest::TransactionIdsByAddresses {
                addresses: transparent,
                height_range: height_range.clone(),
            });
        }
        if !pq.is_empty() {
            requests.push(ReadRequest::TransactionIdsByPqKeys {
                keys: pq,
                height_range,
            });
        }

        // A transaction that spends a transparent coin into a PQ coin is in both answers, at
        // the same location, so the map keeps it once.
        let mut tx_ids = BTreeMap::new();
        for response in call_at_one_tip(&read_state, requests).await? {
            match response {
                ReadResponse::AddressesTransactionIds(answer)
                | ReadResponse::PqKeysTransactionIds(answer) => tx_ids.extend(answer),
                _ => unreachable!("unmatched response to a transaction IDs request"),
            }
        }

        // The map is ordered by transaction location, which is chain order.
        Ok(tx_ids.values().map(ToString::to_string).collect())
    }

    async fn get_address_utxos(
        &self,
        utxos_request: GetAddressUtxosRequest,
    ) -> Result<GetAddressUtxosResponse> {
        let mut response_utxos = vec![];

        let ValidAddresses { transparent, pq } = utxos_request.valid_addresses(&self.network)?;

        // The transparent request always runs, because its answer holds the tip for
        // `chainInfo`.
        let mut requests = vec![ReadRequest::UtxosByAddresses(transparent)];
        if !pq.is_empty() {
            requests.push(ReadRequest::UtxosByPqKeys(pq));
        }

        let mut responses = call_at_one_tip(&self.read_state, requests)
            .await?
            .into_iter();
        let utxos = match responses.next() {
            Some(ReadResponse::AddressUtxos(utxos)) => utxos,
            _ => unreachable!("unmatched response to a UtxosByAddresses request"),
        };
        let pq_utxos = responses.next().map(|response| match response {
            ReadResponse::PqKeyUtxos(pq_utxos) => pq_utxos,
            _ => unreachable!("unmatched response to a UtxosByPqKeys request"),
        });

        let mut last_output_location = OutputLocation::from_usize(Height(0), 0, 0);

        for utxo_data in utxos.utxos() {
            let address = utxo_data.0;
            let txid = *utxo_data.1;
            let height = utxo_data.2.height();
            let output_index = utxo_data.2.output_index();
            let script = utxo_data.3.lock_script.clone();
            let satoshis = u64::from(utxo_data.3.value);

            let output_location = *utxo_data.2;
            // Check that the returned UTXOs are in chain order.
            assert!(
                output_location > last_output_location,
                "UTXOs were not in chain order:\n\
                     {output_location:?} {address:?} {txid:?} was after:\n\
                     {last_output_location:?}",
            );

            let entry = Utxo {
                address: address.into(),
                txid,
                output_index,
                script,
                satoshis,
                height,
            };
            response_utxos.push((output_location, entry));

            last_output_location = output_location;
        }

        if let Some(pq_utxos) = pq_utxos {
            let network_kind = self.network.kind();
            response_utxos.extend(pq_utxos.utxos().map(|(output, txid, location)| {
                let entry = Utxo {
                    address: UtxoAddress::Pq(transparent::PqAddress::new(
                        network_kind,
                        output.lock,
                    )),
                    txid: *txid,
                    output_index: location.output_index(),
                    script: transparent::Script::new(&[]),
                    satoshis: u64::from(output.value()),
                    height: location.height(),
                };
                (*location, entry)
            }));

            // Both answers are in chain order, so a stable sort merges them.
            response_utxos.sort_by_key(|(location, _)| *location);
        }
        let response_utxos = response_utxos.into_iter().map(|(_, entry)| entry).collect();

        if !utxos_request.chain_info {
            Ok(GetAddressUtxosResponse::Utxos(response_utxos))
        } else {
            let (height, hash) = utxos
                .last_height_and_hash()
                .ok_or_misc_error("No blocks in state")?;

            Ok(GetAddressUtxosResponse::UtxosAndChainInfo(
                GetAddressUtxosResponseObject {
                    utxos: response_utxos,
                    hash,
                    height,
                },
            ))
        }
    }

    fn stop(&self) -> Result<String> {
        #[cfg(not(target_os = "windows"))]
        if self.network.is_regtest() {
            match unix::raise_interrupt() {
                Ok(_) => Ok("Zakura server stopping".to_string()),
                Err(error) => Err(ErrorObject::new(
                    ErrorCode::InternalError,
                    format!("Failed to shut down: {error}").as_str(),
                )),
            }
        } else {
            Err(ErrorObject::new(
                ErrorCode::MethodNotFound,
                "stop is only available on regtest networks",
            ))
        }
        #[cfg(target_os = "windows")]
        Err(ErrorObject::new(
            ErrorCode::MethodNotFound,
            "stop is not available in windows targets",
        ))
    }

    fn get_block_count(&self) -> Result<u32> {
        best_chain_tip_height(&self.latest_chain_tip).map(|height| height.0)
    }

    async fn get_block_hash(&self, index: i32) -> Result<GetBlockHashResponse> {
        let read_state = self.read_state.clone();
        let latest_chain_tip = self.latest_chain_tip.clone();

        // TODO: look up this height as part of the state request?
        let tip_height = best_chain_tip_height(&latest_chain_tip)?;

        let height = height_from_signed_int(index, tip_height)?;

        let request = zakura_state::ReadRequest::BestChainBlockHash(height);
        let response = call_service(read_state, request).await?;

        match response {
            zakura_state::ReadResponse::BlockHash(Some(hash)) => Ok(GetBlockHashResponse(hash)),
            zakura_state::ReadResponse::BlockHash(None) => Err(ErrorObject::new(
                server::error::LegacyCode::InvalidParameter,
                "Block not found",
            )),
            _ => unreachable!("unmatched response to a block request"),
        }
    }

    async fn get_block_template(
        &self,
        parameters: Option<GetBlockTemplateParameters>,
    ) -> Result<GetBlockTemplateResponse> {
        use types::get_block_template::{
            check_parameters, check_synced_to_tip, fetch_chain_info, fetch_mempool_transactions,
            validate_block_proposal,
        };

        // Clone Services
        let mempool = self.mempool.clone();
        let mut latest_chain_tip = self.latest_chain_tip.clone();
        let read_state = self.read_state.clone();

        if let Some(HexData(block_proposal_bytes)) = parameters
            .as_ref()
            .and_then(GetBlockTemplateParameters::block_proposal_data)
        {
            return validate_block_proposal(
                self.gbt.block_verifier_router(),
                block_proposal_bytes,
                &self.network,
                latest_chain_tip,
                self.gbt.prepared_candidates(),
                parameters
                    .as_ref()
                    .and_then(|params| params.work_id.as_deref()),
            )
            .await;
        }

        // To implement long polling correctly, we split this RPC into multiple phases.
        check_parameters(&parameters)?;
        let compact_work = parameters.as_ref().is_some_and(|params| {
            params
                .capabilities
                .contains(&types::get_block_template::GetBlockTemplateCapability::CompactWork)
        });

        let request_id = next_request_id();
        let request_started = std::time::Instant::now();
        let mut wait_reason = WaitReason::Immediate;

        let client_long_poll_id = parameters.as_ref().and_then(|params| params.long_poll_id);
        let mut template_rejections = self.gbt.template_rejections.subscribe();

        let miner_params = self
            .gbt
            .miner_params()
            .ok_or_error(0, "miner parameters are required for get_block_template: mining.miner_address is unset, or the node refused it at startup")?;

        // A template can be superseded while it is being built: the tip moves (a new
        // block, or an equal-height reorg), a concurrent caller selects a newer parent,
        // or the rejection revision changes outside fallback mode. Returning an error
        // for that makes miners drop their current job (the internal miner backs off for
        // 20 seconds) even though fresh work is one read away, so rebuild from current
        // state instead. The bound guards against pathological tip or rejection churn.
        let mut max_time_reached = false;
        'rebuild: for rebuild in 0..=MAX_TEMPLATE_REBUILDS {
            if rebuild > 0 {
                metrics::counter!("mining.template.rebuilt").increment(1);
                tracing::debug!(
                    rebuild,
                    "template superseded before it was returned; rebuilding on the current tip"
                );
            }

            // - Checks and fetches that can change during long polling
            //
            // Set up the loop.
            // The loop returns the server long poll ID, which should be different to the client one.
            let (server_long_poll_id, chain_info, mempool_txs, mempool_tx_deps, submit_old) = loop {
                // Check if we are synced to the tip.
                // The result of this check can change during long polling.
                //
                // Optional TODO:
                // - add `async changed()` method to ChainSyncStatus (like `ChainTip`)
                check_synced_to_tip(&self.network, latest_chain_tip.clone())?;
                // TODO: return an error if we have no peers, like `zcashd` does,
                //       and add a developer config that mines regardless of how many peers we have.
                // https://github.com/zcash/zcash/blob/6fdd9f1b81d3b228326c9826fa10696fc516444b/src/miner.cpp#L865-L880

                // We're just about to fetch state data, then maybe wait for any changes.
                // Mark all the changes before the fetch as seen.
                // Changes are also ignored in any clones made after the mark.
                latest_chain_tip.mark_best_tip_seen();

                // Fetch the state data and local time for the block template:
                // - if the tip block hash changes, we must return from long polling,
                // - if the local clock changes on testnet, we might return from long polling
                //
                // We always return after 90 minutes on mainnet, even if we have the same response,
                // because the max time has been reached.
                let fetch_wall_time = Utc::now();
                let fetch_instant = tokio::time::Instant::now();
                let chain_info @ zakura_state::GetBlockTemplateChainInfo {
                    tip_hash,
                    tip_height,
                    max_time,
                    cur_time,
                    ..
                } = fetch_chain_info(read_state.clone()).await?;
                // Tracking this iteration's parent marks the rejection state it snapshots as seen:
                // this iteration's own parent update is not a reason to wake long polling again.
                let Some(rejection_state) =
                    self.track_template_parent(tip_hash, &mut template_rejections)
                else {
                    continue;
                };

                // A long poll whose ID names an older tip has missed the tip change it waits for:
                // the client sent it after the change, or this loop came back around after it.
                // Answer the way the tip arm below does, instead of waiting for the mempool to
                // process the new block and then building a full template.
                if client_long_poll_id
                    .as_ref()
                    .is_some_and(|client_long_poll_id| {
                        !LongPollInput::new(tip_height, tip_hash, max_time, vec![])
                            .generate_id()
                            .same_tip(client_long_poll_id)
                    })
                {
                    self.gbt
                        .trace
                        .tip_woke(request_id, Some((tip_height, tip_hash)));
                    if let Some(template) = self
                        .new_tip_template(
                            request_id,
                            None,
                            miner_params,
                            &chain_info,
                            &rejection_state,
                            client_long_poll_id.as_ref(),
                        )
                        .await?
                    {
                        return Ok(
                            template.for_miner(compact_work, &self.gbt.prepared_candidates())
                        );
                    }
                    continue 'rebuild;
                }

                // Fetch the mempool data for the block template:
                // - if the mempool transactions change, we might return from long polling.
                //
                // If the chain fork has just changed, miners want to get the new block as fast
                // as possible, rather than wait for transactions to re-verify. This increases
                // miner profits (and any delays can cause chain forks). So we don't wait between
                // the chain tip changing and getting mempool transactions.
                //
                // Optional TODO:
                // - add a `MempoolChange` type with an `async changed()` method (like `ChainTip`)
                let Some((mempool_txs, mempool_tx_deps)) =
                    fetch_mempool_transactions(mempool.clone(), tip_hash)
                        .await?
                        // If the mempool and state responses are out of sync:
                        // - if we are not long polling, omit mempool transactions from the template,
                        // - if we are long polling, continue to the next iteration of the loop to make fresh state and mempool requests.
                        .or_else(|| client_long_poll_id.is_none().then(Default::default))
                else {
                    continue;
                };

                // - Long poll ID calculation
                let mut server_long_poll_id = LongPollInput::new(
                    tip_height,
                    tip_hash,
                    max_time,
                    mempool_txs.iter().map(|tx| tx.transaction.id()),
                )
                .generate_id();
                server_long_poll_id.revision = rejection_state.revision;

                // The loop finishes if:
                // - the client didn't pass a long poll ID,
                // - the server long poll ID is different to the client long poll ID, or
                // - the previous loop iteration waited until the max time.
                if Some(&server_long_poll_id) != client_long_poll_id.as_ref() || max_time_reached {
                    // The template's time range has expired. On testnet, this usually means
                    // minimum difficulty work is now available. On mainnet, this means there has
                    // been 90 minutes without a new block or mempool transaction, which is very
                    // unlikely. So the miner should probably reset anyway.
                    let submit_old = if max_time_reached {
                        Some(false)
                    } else {
                        client_long_poll_id.as_ref().map(|old_long_poll_id| {
                            server_long_poll_id.submit_old(old_long_poll_id)
                        })
                    };

                    break (
                        server_long_poll_id,
                        chain_info,
                        mempool_txs,
                        mempool_tx_deps,
                        submit_old,
                    );
                }

                // - Polling wait conditions
                //
                // TODO: when we're happy with this code, split it into a function.
                //
                // Compact miners can use a full template before the next regular refresh.
                let watch_limit = compact_work
                    .then(|| {
                        let height = tip_height.next().ok()?;
                        let balance = if is_zip234_active(&self.network, height) {
                            Some(
                                parent_nsm_value_balance(
                                    chain_info.value_pools.nsm_value_balance_amount(),
                                )
                                .ok()?,
                            )
                        } else {
                            None
                        };
                        let extra = self.gbt.template_bpv1_proposer(height).map(|_| {
                            zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN
                        });
                        let limit = types::get_block_template::zip317::template_transaction_bytes(
                            &self.network,
                            height,
                            miner_params,
                            balance,
                            extra,
                        )
                        .ok()?;
                        let initial = mempool_txs.iter().map(|tx| tx.transaction.size()).sum();
                        (!pool_fills_template(limit, initial, mempool_txs.len())).then_some(limit)
                    })
                    .flatten();
                let wait_for_mempool_request =
                    wait_for_template_refresh(mempool.clone(), watch_limit);

                // Return immediately if the chain tip has changed.
                // The clone preserves the seen status of the chain tip.
                let mut wait_for_new_tip = latest_chain_tip.clone();
                let wait_for_new_tip = wait_for_new_tip.best_tip_changed();
                // `+2`: we expect the tip to advance by one block before waking us up.
                let precomputed_height = Height(chain_info.tip_height.0 + 2);
                let wait_for_new_tip = async {
                    // Precompute the coinbase tx for an empty block that will sit on the new tip. We
                    // will return this provisional block upon a chain tip change so that miners can
                    // mine on the newest tip, and don't waste their effort on a shorter chain while we
                    // compute a new template for a properly filled block. We do this precomputation
                    // before we start waiting for a new tip since computing the coinbase tx takes a few
                    // seconds if the miner mines to a shielded address, and we want to return fast
                    // when the tip changes.
                    //
                    // An empty body's BPv1 commitment `C` does not depend on the parent, so the
                    // coinbase carries it too. The precompute registers nothing with the
                    // proposer: the new-tip template registers the body under the new parent's
                    // light-client root, which is still unknown here.
                    let bpv1_proposer = self.gbt.template_bpv1_proposer(precomputed_height);
                    let precompute_coinbase = |network, height, params| {
                        let work = TemplateBuildWork::for_coinbase(&network, height, &params);
                        self.gbt.run_template_build(work, move || {
                            let bpv1_commitment = bpv1_proposer
                                .and_then(|proposer| proposer.empty_template_commitment(height));
                            TransactionTemplate::new_coinbase(
                                &network,
                                height,
                                &params,
                                Amount::zero(),
                                None,
                                bpv1_commitment.as_ref().map(|c| c.as_slice()),
                            )
                            .map(|coinbase| {
                                types::get_block_template::PrecomputedCoinbase {
                                    coinbase,
                                    bpv1_commitment,
                                }
                            })
                        })
                    };

                    // ZIP 234 derives the subsidy from the new tip's value pools. Those pools
                    // are unknown until the tip arrives, so this optimization cannot construct
                    // a valid post-activation coinbase in advance.
                    //
                    // A coinbase that can't be built at that height, such as one for a miner
                    // address with no receiver outside a pool frozen there, doesn't end this
                    // wait for the current template. The template for that height reports it.
                    let precomputed_coinbase =
                        if is_zip234_active(&self.network, precomputed_height) {
                            None
                        } else {
                            precompute_coinbase(
                                self.network.clone(),
                                precomputed_height,
                                miner_params.clone(),
                            )
                            .await?
                            .ok()
                        };

                    let _ = wait_for_new_tip.await;

                    Ok::<_, ErrorObject>(precomputed_coinbase)
                };

                // Wait for the template's time range to expire. On testnet, minimum difficulty
                // becomes valid one second after `max_time`, because the last standard difficulty
                // second is still valid. Testnet measures that deadline from the wall clock at the
                // state fetch, so a clamped `cur_time` can't restart it and a slow fetch can't
                // skip it. (On mainnet the time range only expires after a network disconnection,
                // or a rapid drop in hash rate.)
                //
                // A deadline that passed before the fetch, or a zero mainnet wait because
                // `cur_time` was clamped to `max_time`, disables the timer. The request then
                // waits for another change instead of spinning.
                let wait_for_max_time: OptionFuture<_> =
                    if NetworkUpgrade::minimum_difficulty_spacing_for_height(
                        &self.network,
                        tip_height.next().map_misc_error()?,
                    )
                    .is_some()
                    {
                        let wait = (max_time
                            .saturating_add(Duration32::from_seconds(1))
                            .to_chrono()
                            - fetch_wall_time)
                            .to_std()
                            .ok();
                        wait.filter(|wait| !wait.is_zero())
                            .map(|wait| tokio::time::sleep_until(fetch_instant + wait))
                    } else {
                        // Preserve Mainnet's relative wait after the fetches. Its clock sample
                        // can be later than `fetch_instant` if the state read was slow.
                        let wait = max_time.saturating_duration_since(cur_time).to_std();
                        (!wait.is_zero()).then(|| tokio::time::sleep(wait))
                    }
                    .into();

                // Optional TODO:
                // `zcashd` generates the next coinbase transaction while waiting for changes.
                // When Zebra supports shielded coinbase, we might want to do this in parallel.
                // But the coinbase value depends on the selected transactions, so this needs
                // further analysis to check if it actually saves us any time.

                tokio::select! {
                    // Poll the futures in the listed order, for efficiency.
                    // We put the most frequent conditions first.
                    biased;

                    _ = template_rejections.changed() => {
                        wait_reason = WaitReason::Rejection;
                        continue;
                    }

                    // The pool filled a compact template or the refresh timer elapsed.
                    _elapsed = wait_for_mempool_request => {
                        wait_reason = WaitReason::Timer;
                        tracing::debug!(
                            ?max_time,
                            ?cur_time,
                            ?server_long_poll_id,
                            ?client_long_poll_id,
                            MEMPOOL_LONG_POLL_INTERVAL,
                            "checking for a new mempool change"
                        );
                    }

                    precomputed_coinbase = wait_for_new_tip => {
                        self.gbt
                            .trace
                            .tip_woke(request_id, self.latest_chain_tip.best_tip_height_and_hash());
                        let precomputed_coinbase = precomputed_coinbase?;
                        let chain_info = fetch_chain_info(read_state.clone()).await?;
                        let Some(rejection_state) =
                            self.track_template_parent(chain_info.tip_hash, &mut template_rejections)
                        else {
                            continue;
                        };

                        // Discard the precomputed coinbase if our `+2` guess was wrong
                        // (multi-block advance, reorg, or spurious notification) — its
                        // BIP-34 height and subsidies wouldn't match the block.
                        let next_height = chain_info.tip_height.next().map_misc_error()?;
                        let precomputed_coinbase = (next_height == precomputed_height)
                            .then_some(precomputed_coinbase)
                            .flatten();

                        if let Some(template) = self
                            .new_tip_template(
                                request_id,
                                precomputed_coinbase,
                                miner_params,
                                &chain_info,
                                &rejection_state,
                                client_long_poll_id.as_ref(),
                            )
                            .await?
                        {
                            return Ok(template.for_miner(compact_work, &self.gbt.prepared_candidates()));
                        }
                        continue 'rebuild;
                    }

                    // Testnet reaches this when minimum difficulty becomes valid.
                    // Mainnet only reaches it after a long stall.
                    Some(_elapsed) = wait_for_max_time => {
                        wait_reason = WaitReason::MaxTime;
                        // This log is very rare so it's ok to be info.
                        tracing::info!(
                            ?max_time,
                            ?cur_time,
                            ?server_long_poll_id,
                            ?client_long_poll_id,
                            "returning from long poll because max time was reached"
                        );

                        max_time_reached = true;
                    }
                }
            };

            // - Processing fetched data to create a transaction template
            //
            // The template only depends on the previously fetched data.
            // This processing fails only if the coinbase transaction cannot be built.

            tracing::debug!(
                mempool_tx_hashes = ?mempool_txs
                    .iter()
                    .map(|tx| tx.transaction.id().mined_id())
                    .collect::<Vec<_>>(),
                "selecting transactions for the template from the mempool"
            );

            let height = chain_info.tip_height.next().map_misc_error()?;

            // Select mempool transactions by ancestor-package priority.
            // BPv1 eligibility is decided once, here. Selection reserves the 46-byte
            // `OP_RETURN BP version C` coinbase output, and the build receives the same
            // answer, so the commitment output never pushes a template past `MAX_BLOCK_BYTES`.
            // This reservation must share one coinbase size estimate with the 46-byte miner
            // mesh output (#2666), so a template can carry both.
            let bpv1_proposer = self.gbt.template_bpv1_proposer(height);
            let extra_coinbase_null_data_len = bpv1_proposer
                .as_ref()
                .map(|_| zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN);
            let nsm_value_balance = if is_zip234_active(&self.network, height) {
                Some(
                    parent_nsm_value_balance(chain_info.value_pools.nsm_value_balance_amount())
                        .map_misc_error()?,
                )
            } else {
                None
            };
            let selection_started = std::time::Instant::now();
            let indexes_pool = !mempool_tx_deps.dependencies().is_empty();
            let (network, selection_params) = (self.network.clone(), miner_params.clone());
            let select = move || {
                types::get_block_template::zip317::select_mempool_transactions(
                    &network,
                    height,
                    &selection_params,
                    nsm_value_balance,
                    mempool_txs,
                    mempool_tx_deps,
                    extra_coinbase_null_data_len,
                )
            };
            // Indexing a full pool takes too long for an async worker. Without dependencies,
            // selection only reads the start of the pool's order.
            let mempool_txs = if indexes_pool {
                tokio::task::spawn_blocking(select).await.map_misc_error()?
            } else {
                select()
            }
            .map_misc_error()?;
            let selection = selection_started.elapsed();

            tracing::debug!(
                selected_mempool_tx_hashes = ?mempool_txs
                    .iter()
                    .map(|#[cfg(not(test))] tx, #[cfg(test)] (_, tx)| tx.transaction.id().mined_id())
                    .collect::<Vec<_>>(),
                "selected transactions for the template from the mempool"
            );

            // - After this point, the template only depends on the previously fetched data.

            let (template, build_times) = self
                .build_mining_template(
                    None,
                    miner_params,
                    &chain_info,
                    server_long_poll_id,
                    mempool_txs,
                    submit_old,
                    bpv1_proposer,
                )
                .await?;
            let response = self
                .finish_mining_template(template, &chain_info, miner_params)
                .await?;
            if let Some(response) = response {
                if let GetBlockTemplateResponse::TemplateMode(template) = &response {
                    self.gbt.trace.full_returned(
                        request_id,
                        template,
                        wait_reason,
                        selection,
                        build_times,
                        request_started.elapsed(),
                    );
                }
                return Ok(response.for_miner(compact_work, &self.gbt.prepared_candidates()));
            }
        }

        Err(ErrorObject::new(0, "template parent changed; retry"))
    }

    async fn submit_block(
        &self,
        HexData(block_bytes): HexData,
        // The work ID is accepted for BIP 22 compatibility and identifies nothing: the verifier
        // looks a prepared candidate up by its content.
        _parameters: Option<SubmitBlockParameters>,
    ) -> Result<SubmitBlockResponse> {
        let submitted_at = std::time::Instant::now();
        let block = match self
            .gbt
            .prepared_candidates()
            .decode_submitted(&block_bytes)
        {
            Some(block) => block,
            None => match Block::zcash_deserialize_bounded(&mut block_bytes.as_slice()) {
                Ok(block) => Arc::new(block),
                Err(error) => {
                    tracing::info!(
                        ?error,
                        "submit block failed: block bytes could not be deserialized into a structurally valid block"
                    );

                    return Ok(SubmitBlockErrorResponse::Rejected.into());
                }
            },
        };
        self.run_mined_block_lifecycle(
            block,
            submitted_at,
            MinedBlockSubmission::FullBlock,
            None,
            false,
        )
        .await
    }

    async fn submit_solution(
        &self,
        SubmitSolutionParameters { work_id, header }: SubmitSolutionParameters,
    ) -> Result<SubmitSolutionResponse> {
        let submitted_at = std::time::Instant::now();
        tracing::debug!(target: "bpv1_stage", %work_id, "solution_rpc_start");
        let HexData(header_bytes) = header;
        let mut remaining_header_bytes = header_bytes.as_slice();
        let header: Header = match Header::zcash_deserialize(&mut remaining_header_bytes) {
            Ok(header) => header,
            Err(error) => {
                tracing::info!(?error, "submit solution rejected a malformed block header");
                return Ok(SubmitSolutionErrorResponse::Rejected.into());
            }
        };
        if !remaining_header_bytes.is_empty() {
            tracing::info!("submit solution rejected trailing block header bytes");
            return Ok(SubmitSolutionErrorResponse::Rejected.into());
        }

        let reconstruction_start = std::time::Instant::now();
        let cache = self.gbt.prepared_candidates();
        let resolved = match cache.resolve(&work_id, header).or_else(|error| {
            if error != ResolvePreparedCandidateError::StaleWork
                || self.latest_chain_tip.best_tip_hash() != Some(header.previous_block_hash)
            {
                return Err(error);
            }
            let pending = match cache.resolve_pending(&work_id, header) {
                // The worker can promote the template between the two lookups.
                Err(ResolvePreparedCandidateError::StaleWork) => {
                    return cache.resolve(&work_id, header);
                }
                result => result?,
            };
            let state = self.gbt.template_rejections.borrow();
            if state.parent != Some(header.previous_block_hash) || state.withdrawn(&work_id) {
                return Err(error);
            }
            Ok(pending)
        }) {
            Ok(resolved) => resolved,
            Err(ResolvePreparedCandidateError::StaleWork) => {
                metrics::counter!("mining.compact_submission.stale_work").increment(1);
                return Ok(SubmitSolutionErrorResponse::StaleWork.into());
            }
            Err(ResolvePreparedCandidateError::CandidateMismatch) => {
                metrics::counter!("mining.compact_submission.candidate_mismatches").increment(1);
                return Ok(SubmitSolutionErrorResponse::CandidateMismatch.into());
            }
        };
        tracing::debug!(target: "bpv1_stage", %work_id, block_id = ?resolved.block.hash(), micros = reconstruction_start.elapsed().as_micros() as u64, "solution_resolved");
        metrics::histogram!("mining.compact_submission.reconstruction.duration_seconds")
            .record(reconstruction_start.elapsed().as_secs_f64());

        let response = self
            .run_mined_block_lifecycle(
                resolved.block,
                submitted_at,
                MinedBlockSubmission::CompactHeader,
                resolved.server_transactions_size,
                resolved.keeps_prepared_time,
            )
            .await?;
        if response == SubmitBlockResponse::Accepted {
            metrics::counter!("mining.compact_submission.accepted").increment(1);
        }
        Ok(response.into())
    }

    async fn get_mining_info(&self) -> Result<GetMiningInfoResponse> {
        let network = self.network.clone();
        let read_state = self.read_state.clone();

        let chain_tip = self.latest_chain_tip.clone();
        let tip_height = chain_tip.best_tip_height().unwrap_or(Height(0)).0;

        let mut current_block_tx = None;
        if tip_height > 0 {
            let mined_tx_ids = chain_tip.best_tip_mined_transaction_ids();
            current_block_tx =
                (!mined_tx_ids.is_empty()).then(|| mined_tx_ids.len().saturating_sub(1));
        }

        let solution_rate_fut = self.get_network_sol_ps(None, None);
        // Get the current block size.
        let mut current_block_size = None;
        if tip_height > 0 {
            let request = zakura_state::ReadRequest::TipBlockSize;
            let response: zakura_state::ReadResponse = call_service(read_state, request).await?;
            current_block_size = match response {
                zakura_state::ReadResponse::TipBlockSize(Some(block_size)) => Some(block_size),
                _ => None,
            };
        }

        Ok(GetMiningInfoResponse::new_internal(
            tip_height,
            current_block_size,
            current_block_tx,
            network,
            solution_rate_fut.await?,
        ))
    }

    async fn get_network_sol_ps(
        &self,
        num_blocks: Option<i32>,
        height: Option<i32>,
    ) -> Result<u64> {
        // Default height is the tip height if not supplied. Negative values also mean the tip
        // height. Since negative values aren't valid heights, we can just use the conversion.
        let height = height.and_then(|height| height.try_into_height().ok());

        // Default number of blocks is 120 if not supplied.
        let num_blocks = num_blocks.unwrap_or(DEFAULT_SOLUTION_RATE_WINDOW_SIZE);
        let num_blocks = match usize::try_from(num_blocks) {
            Ok(num_blocks) if num_blocks >= 1 => num_blocks,
            // But if it is 0 or negative, it uses the proof of work averaging window at the
            // requested height. The state starts at the tip if the height is above it.
            _ => {
                let window_height = height
                    .into_iter()
                    .chain(self.latest_chain_tip.best_tip_height())
                    .min()
                    .unwrap_or(Height(0));
                NetworkUpgrade::averaging_window_for_height(&self.network, window_height)
            }
        };

        let mut read_state = self.read_state.clone();

        let request = ReadRequest::SolutionRate { num_blocks, height };

        let response = read_state
            .ready()
            .and_then(|service| service.call(request))
            .await
            .map_error(0)?;

        let solution_rate = match response {
            // zcashd returns a 0 rate when the calculation is invalid
            ReadResponse::SolutionRate(solution_rate) => solution_rate.unwrap_or_default(),

            _ => unreachable!("unmatched response to a solution rate request"),
        };

        // The RPC response stays u64 for zcashd compatibility, but cumulative work is exact
        // 256-bit. A custom network that relaxes the difficulty-adjustment check (see
        // `disable_pow` in `zakura-state`'s contextual validation) can declare a target low
        // enough to push the rate past u64, so saturate rather than panic.
        Ok(solution_rate.min(U256::from(u64::MAX)).as_u64())
    }

    async fn get_network_hash_ps(
        &self,
        num_blocks: Option<i32>,
        height: Option<i32>,
    ) -> Result<u64> {
        self.get_network_sol_ps(num_blocks, height).await
    }

    async fn get_network_info(&self) -> Result<GetNetworkInfoResponse> {
        let version = GetInfoResponse::version_from_string(&self.build_version)
            .expect("invalid version string");

        let subversion = self.user_agent.clone();

        let protocol_version = zakura_network::constants::CURRENT_NETWORK_PROTOCOL_VERSION.0;

        let local_services = format!("{:016x}", self.local_services);

        // Deprecated: zcashd always returns 0.
        let timeoffset = 0;

        let connections = self.address_book.recently_live_peers(Utc::now()).len();

        // TODO: make `limited`, `reachable`, and `proxy` dynamic if Zebra supports network filtering
        let networks = vec![
            NetworkInfo::new("ipv4".to_string(), false, true, "".to_string(), false),
            NetworkInfo::new("ipv6".to_string(), false, true, "".to_string(), false),
            NetworkInfo::new("onion".to_string(), false, false, "".to_string(), false),
        ];

        let relay_fee = zakura_chain::transaction::zip317::MIN_MEMPOOL_TX_FEE_RATE as f64
            / (zakura_chain::amount::COIN as f64);

        // TODO: populate local addresses when Zebra supports exposing bound or advertised addresses
        let local_addresses = vec![];

        // TODO: return network-level warnings, if Zebra supports them in the future
        let warnings = "".to_string();

        let response = GetNetworkInfoResponse {
            version,
            subversion,
            protocol_version,
            local_services,
            timeoffset,
            connections,
            networks,
            relay_fee,
            local_addresses,
            warnings,
        };

        Ok(response)
    }

    async fn get_peer_info(&self) -> Result<Vec<PeerInfo>> {
        let address_book = self.address_book.clone();
        if let Some(connected_peers) = address_book.connected_peers() {
            return Ok(connected_peers.into_iter().map(PeerInfo::from).collect());
        }

        Ok(address_book
            .recently_live_peers(chrono::Utc::now())
            .into_iter()
            .map(PeerInfo::from)
            .collect())
    }

    async fn get_miner_mesh_info(&self) -> Result<GetMinerMeshInfoResponse> {
        let MinerMeshSources { coverage, endpoint } = &self.miner_mesh;
        let miner_params = self.gbt.miner_params();
        let node = MeshNode {
            node_id: endpoint
                .as_ref()
                .map(|endpoint| *endpoint.local_node_id().as_bytes()),
            announced_gateway: miner_params
                .and_then(|params| params.mesh_commitment())
                .map(|commitment| commitment.gateway_id()),
            mining: miner_params.is_some(),
            synced: synced_to_tip(&self.network, &self.latest_chain_tip).is_ok(),
        };
        let places = endpoint
            .as_ref()
            .map(|endpoint| endpoint.connection_places());
        let coverage = coverage.as_ref().map(|coverage| coverage.borrow().clone());

        Ok(GetMinerMeshInfoResponse::new(
            node,
            coverage.as_ref(),
            places.as_ref(),
        ))
    }

    async fn ping(&self) -> Result<()> {
        tracing::debug!("Receiving ping request via RPC");

        // TODO: Send Message::Ping(nonce) to all connected peers,
        // and track response round-trip time for getpeerinfo's pingtime/pingwait fields.

        Ok(())
    }

    async fn validate_address(&self, raw_address: String) -> Result<ValidateAddressResponse> {
        let network = self.network.clone();

        validate_address(network, raw_address)
    }

    async fn z_validate_address(&self, raw_address: String) -> Result<ZValidateAddressResponse> {
        let network = self.network.clone();

        z_validate_address(network, raw_address)
    }

    async fn get_standard_fee(&self) -> Result<GetStandardFeeResponse> {
        Ok(GetStandardFeeResponse {
            standard_fee: transaction::zip317::MARGINAL_FEE.max(1_000),
            version: 0,
        })
    }

    async fn get_block_subsidy(&self, height: Option<u32>) -> Result<GetBlockSubsidyResponse> {
        let net = self.network.clone();

        let height = match height {
            Some(h) => Height(h),
            None => best_chain_tip_height(&self.latest_chain_tip)?,
        };

        // ZIP 234 derives the block subsidy from the NSM value balance after the parent
        // block, so look the parent's chain value pools up when the rules apply.
        let nsm_value_balance = if is_zip234_active(&net, height) {
            let parent = height.previous().map_misc_error()?;

            let zakura_state::ReadResponse::BlockInfo(parent_info) = tokio::time::timeout(
                Duration::from_secs(30),
                call_service(
                    self.read_state.clone(),
                    zakura_state::ReadRequest::BlockInfo(parent.into()),
                ),
            )
            .await
            .map_err(|_| {
                ErrorObject::new(
                    server::error::LegacyCode::Misc,
                    "timed out waiting for parent block information",
                )
            })??
            else {
                unreachable!("unmatched response to a BlockInfo request");
            };

            let parent_info = parent_info.ok_or_misc_error(
                "the ZIP 234 subsidy needs the parent block, which is not in the best chain; \
                 heights can be at most one block above the best chain tip",
            )?;
            Some(
                parent_nsm_value_balance(parent_info.value_pools().nsm_value_balance_amount())
                    .map_misc_error()?,
            )
        } else {
            None
        };

        let subsidy = block_subsidy(height, &net, nsm_value_balance).map_misc_error()?;

        let (mut lockbox_streams, mut funding_streams): (Vec<_>, Vec<_>) =
            funding_stream_values(height, &net, subsidy)
                .map_misc_error()?
                .into_iter()
                // Separate the funding streams into lockbox and non-lockbox streams
                .partition(|(receiver, _)| receiver.is_lockbox());

        let [lockbox_total, funding_streams_total] =
            [&lockbox_streams, &funding_streams].map(|streams| {
                streams
                    .iter()
                    .map(|&(_, amount)| amount)
                    .sum::<std::result::Result<Amount<_>, _>>()
                    .map(Zec::from)
                    .map_misc_error()
            });

        // List lockbox streams in canonical ZIP 248 lockbox ID order, so the order doesn't
        // depend on hashing and scales deterministically to future lockboxes.
        lockbox_streams.sort_unstable_by_key(|(receiver, _)| receiver.lockbox_id());

        // Use the same funding stream order as zcashd
        funding_streams.sort_unstable_by_key(|(receiver, _funding_stream)| {
            ZCASHD_FUNDING_STREAM_ORDER
                .iter()
                .position(|zcashd_receiver| zcashd_receiver == receiver)
        });

        // Every upgrade from NU6 onwards uses the NU6-era funding stream metadata, so this is an
        // ordering comparison: an exact match falls back to pre-NU6 metadata on NU6.1 and later.
        // `NetworkUpgrade`'s variants are ordered by activation height.
        let is_post_nu6 = NetworkUpgrade::current(&net, height) >= NetworkUpgrade::Nu6;

        // Format the funding streams and lockbox streams
        let [funding_streams, lockbox_streams] =
            [funding_streams, lockbox_streams].map(|streams| {
                streams
                    .into_iter()
                    .map(|(receiver, value)| {
                        let address = funding_stream_address(height, &net, receiver);
                        types::subsidy::FundingStream::new_internal(
                            is_post_nu6,
                            receiver,
                            value,
                            address,
                        )
                    })
                    .collect()
            });

        Ok(GetBlockSubsidyResponse {
            miner: miner_subsidy(height, &net, subsidy)
                .map_misc_error()?
                .into(),
            founders: founders_reward(&net, height).into(),
            funding_streams,
            lockbox_streams,
            funding_streams_total: funding_streams_total?,
            lockbox_total: lockbox_total?,
            total_block_subsidy: subsidy.into(),
        })
    }

    async fn get_difficulty(&self) -> Result<f64> {
        chain_tip_difficulty(self.network.clone(), self.read_state.clone(), false).await
    }

    async fn z_list_unified_receivers(
        &self,
        address: String,
    ) -> Result<ZListUnifiedReceiversResponse> {
        use zcash_address::unified::Container;

        let (network, _revision, unified_address): (
            zcash_protocol::consensus::NetworkType,
            zcash_address::unified::Revision,
            zcash_address::unified::Address,
        ) = zcash_address::unified::Encoding::decode(address.clone().as_str()).map_error(0)?;

        // Each answer is a single-receiver address that cannot carry the input's Address
        // Expiry metadata, so an expiring input is refused rather than answered with
        // addresses that never expire.
        if unified_address.items_as_parsed().iter().any(|item| {
            matches!(
                item,
                zcash_address::unified::Uitem::Metadata(
                    zcash_address::unified::MetadataItem::ExpiryHeight(_)
                        | zcash_address::unified::MetadataItem::ExpiryTime(_)
                )
            )
        }) {
            return Err("Unified Address must not carry an expiry")
                .map_error(server::error::LegacyCode::InvalidParameter);
        }

        let mut p2pkh = None;
        let mut p2sh = None;
        let mut orchard = None;
        let mut sapling = None;

        for item in unified_address.items() {
            match item {
                zcash_address::unified::Receiver::Orchard(data) => {
                    if bool::from(orchard::Address::from_raw_address_bytes(&data).is_none()) {
                        return Err("Unified Address contains an invalid Orchard receiver")
                            .map_error(server::error::LegacyCode::InvalidParameter);
                    }
                    let addr = zcash_address::unified::Address::try_from_items(
                        zcash_address::unified::Revision::R0,
                        vec![zcash_address::unified::Uitem::Data(item)],
                    )
                    .expect("using data already decoded as valid");
                    orchard = Some(addr.encode(&network));
                }
                zcash_address::unified::Receiver::Sapling(data) => {
                    let addr = zakura_chain::primitives::Address::try_from_sapling(network, data)
                        .map_error(server::error::LegacyCode::InvalidParameter)?;
                    sapling = Some(addr.payment_address().unwrap_or_default());
                }
                zcash_address::unified::Receiver::P2pkh(data) => {
                    let addr = zakura_chain::primitives::Address::try_from_transparent_p2pkh(
                        network, data,
                    )
                    .expect("using data already decoded as valid");
                    p2pkh = Some(addr.payment_address().unwrap_or_default());
                }
                zcash_address::unified::Receiver::P2sh(data) => {
                    let addr =
                        zakura_chain::primitives::Address::try_from_transparent_p2sh(network, data)
                            .expect("using data already decoded as valid");
                    p2sh = Some(addr.payment_address().unwrap_or_default());
                }
                // This method answers with one address string per receiver, and the
                // response has no field for a post-quantum receiver. Its commitment cannot
                // be rendered as a transparent address, so it is left out rather than
                // reported wrongly. A PQ-only address therefore returns no fields.
                zcash_address::unified::Receiver::PqTransparent(_) => (),
                _ => (),
            }
        }

        Ok(ZListUnifiedReceiversResponse::new(
            orchard, sapling, p2pkh, p2sh,
        ))
    }

    async fn invalidate_block(&self, block_hash: String) -> Result<()> {
        let block_hash = block_hash
            .parse()
            .map_error(server::error::LegacyCode::InvalidParameter)?;

        call_service(
            self.state.clone(),
            zakura_state::Request::InvalidateBlock(block_hash),
        )
        .await
        .map(|rsp| assert_eq!(rsp, zakura_state::Response::Invalidated(block_hash)))
    }

    async fn reconsider_block(&self, block_hash: String) -> Result<Vec<block::Hash>> {
        let block_hash = block_hash
            .parse()
            .map_error(server::error::LegacyCode::InvalidParameter)?;

        call_service(
            self.state.clone(),
            zakura_state::Request::ReconsiderBlock(block_hash),
        )
        .await
        .map(|rsp| match rsp {
            zakura_state::Response::Reconsidered(block_hashes) => block_hashes,
            _ => unreachable!("unmatched response to a reconsider block request"),
        })
    }

    async fn precious_block(&self, block_hash: String) -> Result<()> {
        let block_hash = block_hash
            .parse()
            .map_error(server::error::LegacyCode::InvalidParameter)?;

        match self
            .state
            .clone()
            .oneshot(zakura_state::Request::PreciousBlock(block_hash))
            .await
        {
            Ok(zakura_state::Response::Precious) => Ok(()),
            Ok(_) => unreachable!("unmatched response to a precious block request"),
            Err(error) => match error.downcast_ref::<zakura_state::PreciousError>() {
                Some(zakura_state::PreciousError::BlockNotFound(_)) => Err(ErrorObject::new(
                    server::error::LegacyCode::InvalidAddressOrKey,
                    "Block not found",
                )),
                _ => Err(error).map_misc_error(),
            },
        }
    }

    async fn generate(&self, num_blocks: u32) -> Result<Vec<Hash>> {
        let mut rpc = self.clone();
        let network = self.network.clone();

        if !network.disable_pow() {
            return Err(ErrorObject::new(
                0,
                "generate is only supported on networks where PoW is disabled",
            ));
        }

        let mut block_hashes = Vec::new();
        for _ in 0..num_blocks {
            // Use random coinbase data in order to ensure the coinbase transaction is unique. This
            // is useful for tests that exercise forks, since otherwise the coinbase txs of blocks
            // with the same height across different forks would be identical.
            rpc.gbt.randomize_coinbase_data();

            let block_template = rpc.get_block_template(None).await.map_misc_error()?;

            let GetBlockTemplateResponse::TemplateMode(block_template) = block_template else {
                return Err(ErrorObject::new(0, "error generating block template"));
            };

            let proposal_block = proposal_block_from_template(
                &block_template,
                BlockTemplateTimeSource::CurTime,
                &network,
            )
            .map_misc_error()?;

            let hex_proposal_block =
                HexData(proposal_block.zcash_serialize_to_vec().map_misc_error()?);

            let r = rpc
                .submit_block(hex_proposal_block, None)
                .await
                .map_misc_error()?;
            match r {
                SubmitBlockResponse::Accepted => { /* pass */ }
                SubmitBlockResponse::ErrorResponse(response) => {
                    return Err(ErrorObject::new(
                        server::error::LegacyCode::Misc,
                        format!("block was rejected: {response:?}"),
                    ));
                }
            }

            block_hashes.push(GetBlockHashResponse(proposal_block.hash()));
        }

        Ok(block_hashes)
    }

    async fn add_node(
        &self,
        addr: zakura_network::PeerSocketAddr,
        command: AddNodeCommand,
    ) -> Result<()> {
        if self.network.is_regtest() {
            match command {
                AddNodeCommand::Add => {
                    tracing::info!(?addr, "adding peer address to the address book");
                    if self.address_book.clone().add_peer(addr) {
                        Ok(())
                    } else {
                        return Err(ErrorObject::new(
                            server::error::LegacyCode::ClientNodeAlreadyAdded,
                            format!("peer address was already present in the address book: {addr}"),
                        ));
                    }
                }
            }
        } else {
            return Err(ErrorObject::new(
                ErrorCode::InvalidParams,
                "addnode command is only supported on regtest",
            ));
        }
    }

    fn openrpc(&self) -> Result<serde_json::Value> {
        Ok(openrpc::render(self.rpc_surface))
    }
    async fn get_tx_out(
        &self,
        txid: String,
        n: u32,
        include_mempool: Option<bool>,
    ) -> Result<GetTxOutResponse> {
        let txid = transaction::Hash::from_hex(txid)
            .map_error(server::error::LegacyCode::InvalidParameter)?;

        let outpoint = transparent::OutPoint {
            hash: txid,
            index: n,
        };

        // Optional mempool path
        if include_mempool.unwrap_or(true) {
            let rsp = call_service(
                self.mempool.clone(),
                mempool::Request::UnspentOutput(outpoint),
            )
            .await?;

            match rsp {
                // Return the output found in the mempool
                mempool::Response::TransparentOutput(Some(CreatedOrSpent::Created {
                    output,
                    tx_version,
                    last_seen_hash,
                })) => {
                    return Ok(GetTxOutResponse(Some(
                        types::transaction::OutputObject::from_output(
                            &output,
                            last_seen_hash.to_string(),
                            0,
                            tx_version,
                            false,
                            self.network(),
                        ),
                    )))
                }
                mempool::Response::TransparentOutput(Some(CreatedOrSpent::Spent)) => {
                    return Ok(GetTxOutResponse(None))
                }
                mempool::Response::TransparentOutput(None) => {}
                _ => unreachable!("unmatched response to an `UnspentOutput` request"),
            };
        }

        // TODO: Ensure that the returned tip hash is always valid for the response, i.e. that Zebra can't return a tip that
        //       hadn't yet included the queried transaction output.

        // Get the best block tip hash
        let tip_rsp = call_service(self.read_state.clone(), zakura_state::ReadRequest::Tip).await?;

        let best_block_hash = match tip_rsp {
            zakura_state::ReadResponse::Tip(tip) => tip.ok_or_misc_error("No blocks in state")?.1,
            _ => unreachable!("unmatched response to a `Tip` request"),
        };

        // State path
        let rsp = call_service(
            self.read_state.clone(),
            zakura_state::ReadRequest::Transaction(txid),
        )
        .await?;

        match rsp {
            zakura_state::ReadResponse::Transaction(Some(tx)) => {
                let outputs = tx.tx.outputs();
                let index: usize = n.try_into().expect("u32 always fits in usize");
                let output = match outputs.get(index) {
                    Some(output) => output,
                    // return null if the output is not found
                    None => return Ok(GetTxOutResponse(None)),
                };

                // Prune state outputs that are spent
                let is_spent = {
                    let rsp = call_service(
                        self.read_state.clone(),
                        zakura_state::ReadRequest::IsTransparentOutputSpent(outpoint),
                    )
                    .await?;

                    match rsp {
                        zakura_state::ReadResponse::IsTransparentOutputSpent(spent) => spent,
                        _ => unreachable!(
                            "unmatched response to an `IsTransparentOutputSpent` request"
                        ),
                    }
                };

                if is_spent {
                    return Ok(GetTxOutResponse(None));
                }

                Ok(GetTxOutResponse(Some(
                    types::transaction::OutputObject::from_output(
                        output,
                        best_block_hash.to_string(),
                        tx.confirmations,
                        tx.tx.version(),
                        tx.tx.is_coinbase(),
                        self.network(),
                    ),
                )))
            }
            zakura_state::ReadResponse::Transaction(None) => Ok(GetTxOutResponse(None)),
            _ => unreachable!("unmatched response to a `Transaction` request"),
        }
    }
}

// TODO: Move the code below to separate modules.

/// Returns the best chain tip height of `latest_chain_tip`,
/// or an RPC error if there are no blocks in the state.
pub fn best_chain_tip_height<Tip>(latest_chain_tip: &Tip) -> Result<Height>
where
    Tip: ChainTip + Clone + Send + Sync + 'static,
{
    latest_chain_tip
        .best_tip_height()
        .ok_or_misc_error("No blocks in state")
}

/// Response to a `getinfo` RPC request.
///
/// See the notes for the [`RpcServer::get_info` method].
#[allow(clippy::too_many_arguments)]
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct GetInfoResponse {
    /// The node version
    version: u64,

    /// The node version build number
    #[getset(get = "pub")]
    build: String,

    /// The server sub-version identifier, used as the network protocol user-agent
    #[getset(get = "pub")]
    subversion: String,

    /// The protocol version
    #[serde(rename = "protocolversion")]
    #[getset(get_copy = "pub")]
    protocol_version: u32,

    /// The current number of blocks processed in the server
    #[getset(get_copy = "pub")]
    blocks: u32,

    /// The total (inbound and outbound) number of connections the node has
    #[getset(get_copy = "pub")]
    connections: usize,

    /// The proxy (if any) used by the server. Currently always `None` in Zebra.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    proxy: Option<String>,

    /// The current network difficulty
    #[getset(get_copy = "pub")]
    difficulty: f64,

    /// True if the server is running in testnet mode, false otherwise
    #[getset(get_copy = "pub")]
    testnet: bool,

    /// The minimum transaction fee in ZEC/kB
    #[serde(rename = "paytxfee")]
    #[getset(get_copy = "pub")]
    pay_tx_fee: f64,

    /// The minimum relay fee for non-free transactions in ZEC/kB
    #[serde(rename = "relayfee")]
    #[getset(get_copy = "pub")]
    relay_fee: f64,

    /// The last error or warning message, or "no errors" if there are no errors
    #[getset(get = "pub")]
    errors: String,

    /// The time of the last error or warning message, or "no errors timestamp" if there are no errors
    #[serde(rename = "errorstimestamp")]
    #[getset(get_copy = "pub")]
    errors_timestamp: i64,
}

impl GetInfoResponse {
    /// The node version.
    pub fn raw_version(&self) -> u64 {
        self.version
    }
}

impl Default for GetInfoResponse {
    fn default() -> Self {
        GetInfoResponse {
            version: 0,
            build: "some build version".to_string(),
            subversion: "some subversion".to_string(),
            protocol_version: 0,
            blocks: 0,
            connections: 0,
            proxy: None,
            difficulty: 0.0,
            testnet: false,
            pay_tx_fee: 0.0,
            relay_fee: 0.0,
            errors: "no errors".to_string(),
            errors_timestamp: Utc::now().timestamp(),
        }
    }
}

impl GetInfoResponse {
    /// Returns the contents of [`GetInfoResponse`].
    pub fn into_parts(
        self,
    ) -> (
        u64,
        String,
        String,
        u32,
        u32,
        usize,
        Option<String>,
        f64,
        bool,
        f64,
        f64,
        String,
        i64,
    ) {
        (
            self.version,
            self.build,
            self.subversion,
            self.protocol_version,
            self.blocks,
            self.connections,
            self.proxy,
            self.difficulty,
            self.testnet,
            self.pay_tx_fee,
            self.relay_fee,
            self.errors,
            self.errors_timestamp,
        )
    }

    /// Create the node version number.
    fn version_from_string(build_string: &str) -> Option<u64> {
        let semver_version = semver::Version::parse(build_string.strip_prefix('v')?).ok()?;
        let build_number = semver_version
            .build
            .as_str()
            .split('.')
            .next()
            .and_then(|num_str| num_str.parse::<u64>().ok())
            .unwrap_or_default();

        // https://github.com/zcash/zcash/blob/v6.1.0/src/clientversion.h#L55-L59
        let version_number = 1_000_000 * semver_version.major
            + 10_000 * semver_version.minor
            + 100 * semver_version.patch
            + build_number;

        Some(version_number)
    }
}

/// Seconds subtracted from `getdeprecationinfo`'s estimated halt time.
///
/// Block times vary, so the halt can happen earlier than a spacing-based
/// estimate. Reporting it a day early gives consumers time to act.
const END_OF_SERVICE_ESTIMATE_SAFETY_MARGIN: i64 = 24 * 60 * 60;

/// Returns the target time to mine the blocks above `from` up to `to` on
/// `network`, in seconds.
///
/// Each block counts with the target spacing at its height. The result is
/// negative when `to` is below `from`.
fn target_seconds_between_heights(network: &Network, from: Height, to: Height) -> i64 {
    let low = i64::from(from.0.min(to.0));
    let high = i64::from(from.0.max(to.0));

    let target_spacings: Vec<_> = NetworkUpgrade::target_spacings(network).collect();
    let seconds: i64 = target_spacings
        .iter()
        .enumerate()
        .map(|(index, (start_height, target_spacing))| {
            // The heights in `low + 1..=high` that use this target spacing.
            let first = i64::from(start_height.0).max(low + 1);
            let last = target_spacings
                .get(index + 1)
                .map_or(high, |(next_height, _)| {
                    (i64::from(next_height.0) - 1).min(high)
                });

            (last - first + 1).max(0) * target_spacing.num_seconds()
        })
        .sum();

    if to < from {
        -seconds
    } else {
        seconds
    }
}

/// Response to a `getdeprecationinfo` RPC request.
///
/// See the notes for [`RpcServer::get_deprecation_info`].
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, new)]
pub struct GetDeprecationInfoResponse {
    /// End-of-service information, only present on Mainnet.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    end_of_service: Option<EndOfService>,
}

/// The `end_of_service` object in a [`GetDeprecationInfoResponse`].
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, CopyGetters, new)]
pub struct EndOfService {
    /// The estimated last height this server version supports.
    ///
    /// The node halts when the chain tip goes past this height.
    #[getset(get_copy = "pub")]
    block_height: u32,

    /// Approximate halt time in seconds since the Unix epoch.
    ///
    /// This is reported 24 hours earlier than the spacing-based estimate, so
    /// consumers are warned early when block times vary.
    #[getset(get_copy = "pub")]
    estimated_time: i64,
}

/// Type alias for the array of `GetBlockchainInfoBalance` objects
pub type BlockchainValuePoolBalances = [GetBlockchainInfoBalance; 7];

fn deserialize_blockchain_value_pool_balances<'de, D>(
    deserializer: D,
) -> std::result::Result<BlockchainValuePoolBalances, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value_pools = Vec::<GetBlockchainInfoBalance>::deserialize(deserializer)?;
    blockchain_value_pool_balances_from_vec(value_pools)
}

fn deserialize_optional_blockchain_value_pool_balances<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<BlockchainValuePoolBalances>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<Vec<GetBlockchainInfoBalance>>::deserialize(deserializer)?
        .map(blockchain_value_pool_balances_from_vec)
        .transpose()
}

fn blockchain_value_pool_balances_from_vec<E>(
    mut value_pools: Vec<GetBlockchainInfoBalance>,
) -> std::result::Result<BlockchainValuePoolBalances, E>
where
    E: serde::de::Error,
{
    // Servers without the Ironwood or FDLDF pools leave them off the end.
    let missing_delta = || {
        value_pools
            .iter()
            .any(|pool| pool.value_delta().is_some() || pool.value_delta_zat().is_some())
            .then(Amount::zero)
    };

    match value_pools.len() {
        5 => {
            let delta = missing_delta();
            value_pools.push(GetBlockchainInfoBalance::ironwood(Amount::zero(), delta));
            value_pools.push(GetBlockchainInfoBalance::fdldf(Amount::zero(), delta));
        }
        6 => {
            let delta = missing_delta();
            value_pools.push(GetBlockchainInfoBalance::fdldf(Amount::zero(), delta));
        }
        7 => {}
        len => {
            return Err(E::invalid_length(
                len,
                &"five, six or seven value pool balances",
            ))
        }
    }

    value_pools
        .try_into()
        .map_err(|_| E::custom("invalid value pool balance count"))
}

/// Response to a `getblockchaininfo` RPC request.
///
/// See the notes for the [`RpcServer::get_blockchain_info` method].
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters)]
pub struct GetBlockchainInfoResponse {
    /// Current network name as defined in BIP70 (main, test, regtest)
    #[getset(get = "pub")]
    chain: String,

    /// The current number of blocks processed in the server, numeric
    #[getset(get_copy = "pub")]
    blocks: Height,

    /// The current number of headers we have validated in the best chain, that is,
    /// the height of the best chain.
    #[getset(get_copy = "pub")]
    headers: Height,

    /// The estimated network solution rate in Sol/s.
    #[getset(get_copy = "pub")]
    difficulty: f64,

    /// The verification progress relative to the estimated network chain tip.
    #[serde(rename = "verificationprogress")]
    #[getset(get_copy = "pub")]
    verification_progress: f64,

    /// The total amount of work in the best chain, hex-encoded.
    #[serde(rename = "chainwork")]
    #[getset(get_copy = "pub")]
    chain_work: u64,

    /// Whether this node's blocks are subject to pruning, that is, whether it
    /// runs in pruned storage mode or has already pruned historical data.
    #[getset(get_copy = "pub")]
    pruned: bool,

    /// The lowest height whose block body this node still stores, omitted when
    /// [`pruned`](Self::pruned) is false.
    ///
    /// Zakura prunes raw transaction data, so blocks below this height still
    /// have their headers, transaction IDs, and consensus state — only their
    /// bodies cannot be served. The genesis block is never pruned, so its body
    /// is available below this height too.
    #[serde(
        default,
        rename = "pruneheight",
        skip_serializing_if = "Option::is_none"
    )]
    #[getset(get_copy = "pub")]
    prune_height: Option<Height>,

    /// The estimated size of the block and undo files on disk
    #[getset(get_copy = "pub")]
    size_on_disk: u64,

    /// The current number of note commitments in the commitment tree
    #[getset(get_copy = "pub")]
    commitments: u64,

    /// The hash of the currently best block, in big-endian order, hex-encoded
    #[serde(rename = "bestblockhash", with = "hex")]
    #[getset(get_copy = "pub")]
    best_block_hash: block::Hash,

    /// If syncing, the estimated height of the chain, else the current best height, numeric.
    ///
    /// In Zebra, this is always the height estimate, so it might be a little inaccurate.
    #[serde(rename = "estimatedheight")]
    #[getset(get_copy = "pub")]
    estimated_height: Height,

    /// Chain supply balance
    #[serde(rename = "chainSupply")]
    #[getset(get = "pub")]
    chain_supply: GetBlockchainInfoBalance,

    /// Value pool balances
    #[serde(rename = "valuePools")]
    #[serde(deserialize_with = "deserialize_blockchain_value_pool_balances")]
    #[getset(get = "pub")]
    value_pools: BlockchainValuePoolBalances,

    /// The NSM value balance after the tip, in the same shape as a `valuePools` entry. Absent
    /// when `nsm_value_balance_zat` is.
    #[serde(
        rename = "nsmValueBalance",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[getset(get = "pub")]
    nsm_value_balance: Option<GetBlockchainInfoBalance>,

    /// The ZIP 234 NSM value balance, in zatoshis.
    ///
    /// This is an accounting counter rather than a pool of spendable value: it tracks
    /// historical unclaimed issuance plus scheduled issuance, minus issuance since NU7, and
    /// is what funds reissuance. It is deliberately absent from
    /// [`chain_supply`](Self::chain_supply) and [`value_pools`](Self::value_pools), which
    /// report monetary supply, so that summing those fields still yields the supply.
    ///
    /// The stored counter is signed. Contextual validation requires it to stay non-negative
    /// from NU7 onward, but it carries no such guarantee before then, so clients must accept
    /// a negative value.
    ///
    /// Reported in zatoshis only. There is no `zcashd` field to stay compatible with, and a
    /// ZEC `f64` cannot represent every zatoshi amount exactly.
    ///
    /// `None` means the responding node does not report the counter, which is not the same
    /// as reporting zero: zero is a legitimate balance. Nodes that know the value always
    /// send it. When tip pool values are unavailable, the field is omitted.
    #[serde(
        rename = "nsmValueBalanceZat",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[getset(get_copy = "pub")]
    nsm_value_balance_zat: Option<Amount<NegativeAllowed>>,

    /// Status of network upgrades
    #[getset(get = "pub")]
    upgrades: IndexMap<ConsensusBranchIdHex, NetworkUpgradeInfo>,

    /// Branch IDs of the current and upcoming consensus rules
    #[getset(get_copy = "pub")]
    consensus: TipConsensusBranch,

    /// Zakura's authoritative header-chain state after semantic handoff.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    header_chain: Option<HeaderChainInfo>,

    /// The height that each frozen shielded pool is frozen from, and whether the height is built
    /// into this release or configured. Omitted when no pool has a freeze height.
    #[serde(
        rename = "shieldedPoolFreezes",
        skip_serializing_if = "BTreeMap::is_empty",
        default
    )]
    #[getset(get = "pub")]
    shielded_pool_freezes: BTreeMap<ShieldedPool, ShieldedPoolFreeze>,
}

/// One hash-qualified frontier in the authoritative header-chain state.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, CopyGetters)]
pub struct HeaderChainFrontierInfo {
    /// Exact frontier height.
    #[getset(get_copy = "pub")]
    height: Height,
    /// Exact frontier hash.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    hash: block::Hash,
}

/// Persistent selected-tip body-unavailability alarm details.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, CopyGetters)]
pub struct HeaderChainBodyUnavailableInfo {
    /// Exact selected header whose body is unavailable.
    #[getset(get_copy = "pub")]
    height: Height,
    /// Exact selected header hash.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    hash: block::Hash,
    /// Current retry episode age in seconds.
    #[getset(get_copy = "pub")]
    age_seconds: u64,
    /// Failed deliveries in the current episode.
    #[getset(get_copy = "pub")]
    attempts: u32,
    /// Currently known eligible body suppliers.
    #[getset(get_copy = "pub")]
    suppliers: u32,
}

/// Persistent alarms from the authoritative header-chain state.
#[derive(
    Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Getters, CopyGetters,
)]
pub struct HeaderChainAlarmInfo {
    /// Protected paths prevented resource-bound enforcement.
    #[getset(get_copy = "pub")]
    resource_stalled: bool,
    /// The selected header exhausted its current body-supplier retry episode.
    #[getset(get = "pub")]
    header_best_body_unavailable: Option<HeaderChainBodyUnavailableInfo>,
    /// Deterministic body validation refuted an imported headers-only trust pin.
    #[getset(get = "pub")]
    migrated_pin_refuted: Option<HeaderChainFrontierInfo>,
}

/// User-facing view of the sole committed header-chain publisher.
#[derive(
    Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Getters, CopyGetters,
)]
pub struct HeaderChainInfo {
    /// `integrated` or `headers-only`.
    #[getset(get = "pub")]
    mode: String,
    /// Monotonic durable state version.
    #[getset(get_copy = "pub")]
    state_version: u64,
    /// Meaning and validity boundary of `header_best`.
    #[getset(get = "pub")]
    header_best_semantics: String,
    /// Best locally header-valid frontier.
    /// The header frontier does not claim body validity.
    #[getset(get = "pub")]
    header_best: HeaderChainFrontierInfo,
    /// Best fully body-verified frontier on the selected path.
    #[getset(get = "pub")]
    verified_best: HeaderChainFrontierInfo,
    /// Irreversible local finality frontier.
    #[getset(get = "pub")]
    finalized: HeaderChainFrontierInfo,
    /// Headers-only mode's irreversible local trust warning.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    finality_warning: Option<String>,
    /// Persistent engine alarms.
    #[getset(get = "pub")]
    alarms: HeaderChainAlarmInfo,
}

impl From<zakura_state::HeaderChainFrontier> for HeaderChainFrontierInfo {
    fn from(frontier: zakura_state::HeaderChainFrontier) -> Self {
        Self {
            height: frontier.height,
            hash: frontier.hash,
        }
    }
}

impl HeaderChainInfo {
    fn from_snapshot(
        snapshot: zakura_state::HeaderChainSnapshot,
        now: chrono::DateTime<Utc>,
    ) -> Self {
        let mode = match snapshot.mode {
            zakura_state::HeaderChainMode::Integrated => "integrated",
            zakura_state::HeaderChainMode::HeadersOnly => "headers-only",
        };
        let finality_warning = matches!(snapshot.mode, zakura_state::HeaderChainMode::HeadersOnly)
            .then(|| {
                "headers-only finality is an irreversible local trust decision made 1,000 headers behind header_best; an eclipsed or incomplete view can pin the wrong header-valid branch, and later conflicting greater-work branches are rejected; correctness is relative to the durable finality history, settled-upgrade pins still apply, and a pin refuted after migration to integrated mode requires deleting the migrated header store and resynchronizing".to_string()
            });
        let header_best_body_unavailable = snapshot
            .alarms
            .header_best_body_unavailable
            .filter(|summary| summary.alarmed)
            .map(|summary| HeaderChainBodyUnavailableInfo {
                height: snapshot.frontiers.header_best.height,
                hash: snapshot.frontiers.header_best.hash,
                age_seconds: u64::try_from(
                    now.signed_duration_since(summary.started_at)
                        .num_seconds()
                        .max(0),
                )
                .unwrap_or(u64::MAX),
                attempts: summary.attempts,
                suppliers: summary.suppliers,
            });
        Self {
            mode: mode.to_string(),
            state_version: snapshot.state_version.get(),
            header_best_semantics:
                "best eligible header chain; not a fully valid Zcash chain or body-validity claim"
                    .to_string(),
            header_best: snapshot.frontiers.header_best.into(),
            verified_best: snapshot.frontiers.verified_best.into(),
            finalized: snapshot.frontiers.finalized.into(),
            finality_warning,
            alarms: HeaderChainAlarmInfo {
                resource_stalled: snapshot.alarms.resource_stalled,
                header_best_body_unavailable,
                migrated_pin_refuted: snapshot.alarms.migrated_pin_refuted.map(Into::into),
            },
        }
    }
}

impl Default for GetBlockchainInfoResponse {
    fn default() -> Self {
        Self {
            chain: "main".to_string(),
            blocks: Height(1),
            best_block_hash: block::Hash([0; 32]),
            estimated_height: Height(1),
            chain_supply: GetBlockchainInfoBalance::chain_supply(Default::default()),
            value_pools: GetBlockchainInfoBalance::zero_pools(),
            nsm_value_balance: None,
            nsm_value_balance_zat: None,
            upgrades: IndexMap::new(),
            consensus: TipConsensusBranch {
                chain_tip: ConsensusBranchIdHex(ConsensusBranchId::default()),
                next_block: ConsensusBranchIdHex(ConsensusBranchId::default()),
            },
            headers: Height(1),
            difficulty: 0.0,
            verification_progress: 0.0,
            chain_work: 0,
            pruned: false,
            prune_height: None,
            size_on_disk: 0,
            commitments: 0,
            header_chain: None,
            shielded_pool_freezes: BTreeMap::new(),
        }
    }
}

impl GetBlockchainInfoResponse {
    /// Creates a new [`GetBlockchainInfoResponse`] instance.
    // We don't use derive(new) because the method already existed but the arguments
    // have a different order. No reason to unnecessarily break existing code.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        chain: String,
        blocks: Height,
        best_block_hash: block::Hash,
        estimated_height: Height,
        chain_supply: GetBlockchainInfoBalance,
        value_pools: BlockchainValuePoolBalances,
        upgrades: IndexMap<ConsensusBranchIdHex, NetworkUpgradeInfo>,
        consensus: TipConsensusBranch,
        headers: Height,
        difficulty: f64,
        verification_progress: f64,
        chain_work: u64,
        pruned: bool,
        prune_height: Option<Height>,
        size_on_disk: u64,
        commitments: u64,
    ) -> Self {
        Self {
            chain,
            blocks,
            best_block_hash,
            estimated_height,
            chain_supply,
            value_pools,
            // Left unset so this constructor's signature stays stable; callers that
            // report the ZIP 234 counter set it with `with_nsm_value_balance_zat`.
            nsm_value_balance: None,
            nsm_value_balance_zat: None,
            upgrades,
            consensus,
            headers,
            difficulty,
            verification_progress,
            chain_work,
            pruned,
            prune_height,
            size_on_disk,
            commitments,
            header_chain: None,
            shielded_pool_freezes: BTreeMap::new(),
        }
    }

    /// Sets the ZIP 234 NSM value balance, in zatoshis.
    ///
    /// [`GetBlockchainInfoResponse::new`] predates this field and leaves it unset, so that
    /// adding the field did not change its argument list.
    pub fn with_nsm_value_balance_zat(
        mut self,
        nsm_value_balance_zat: Amount<NegativeAllowed>,
    ) -> Self {
        self.nsm_value_balance_zat = Some(nsm_value_balance_zat);
        self
    }
}

/// A request for [`RpcServer::get_address_balance`].
#[derive(Clone, Debug, Eq, PartialEq, Hash, serde::Deserialize, serde::Serialize)]
#[serde(from = "DGetAddressBalanceRequest")]
pub struct GetAddressBalanceRequest {
    /// A list of transparent address strings.
    addresses: Vec<String>,
}

impl From<DGetAddressBalanceRequest> for GetAddressBalanceRequest {
    fn from(address_strings: DGetAddressBalanceRequest) -> Self {
        match address_strings {
            DGetAddressBalanceRequest::Addresses { addresses } => {
                GetAddressBalanceRequest { addresses }
            }
            DGetAddressBalanceRequest::Address(address) => GetAddressBalanceRequest {
                addresses: vec![address],
            },
        }
    }
}

/// An intermediate type used to deserialize [`GetAddressBalanceRequest`].
#[derive(Clone, Debug, Eq, PartialEq, Hash, serde::Deserialize)]
#[serde(untagged)]
enum DGetAddressBalanceRequest {
    /// A list of address strings.
    Addresses { addresses: Vec<String> },
    /// A single address string.
    Address(String),
}

/// The addresses of an address RPC request, by kind.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ValidAddresses {
    /// The transparent addresses.
    pub transparent: HashSet<Address>,
    /// The locks that the post-quantum (PQ) addresses name.
    pub pq: HashSet<transparent::PqLock>,
}

impl ValidAddresses {
    /// Returns true if an address RPC reads `transparent` from the state: when it names any
    /// transparent address, or when it names no PQ address. An empty request then gets the
    /// answer it got before PQ addresses existed.
    fn reads_transparent(
        transparent: &HashSet<Address>,
        pq: &HashSet<transparent::PqLock>,
    ) -> bool {
        !transparent.is_empty() || pq.is_empty()
    }
}

/// Returns the PQ address that `address` names on `network`, or `None` if `address`
/// does not have a `tu` prefix.
///
/// # Errors
///
/// Returns [`server::error::LegacyCode::InvalidAddressOrKey`] for a `tu` string that is not a
/// PQ address on `network`: another network's, one with another receiver, or an invalid
/// encoding.
fn parse_pq_address(address: &str, network: &Network) -> Option<Result<transparent::PqAddress>> {
    match transparent::PqAddress::parse(address, network.kind()) {
        Ok(address) => Some(Ok(address)),
        Err(transparent::PqAddressError::NotPqPrefix) => None,
        Err(error) => Some(Err(ErrorObject::new(
            server::error::LegacyCode::InvalidAddressOrKey,
            format!("invalid PQ address {address:?}: {error}"),
        ))),
    }
}

/// A collection of validatable addresses
pub trait ValidateAddresses {
    /// Parses the addresses of the request on `network`.
    ///
    /// Each address is a transparent address or a
    /// post-quantum (PQ) address for `network`. `zakura_chain::transparent::PqAddress`
    /// defines the PQ address encoding.
    ///
    /// # Errors
    ///
    /// Returns [`server::error::LegacyCode::InvalidAddressOrKey`] if any address is invalid.
    fn valid_addresses(&self, network: &Network) -> Result<ValidAddresses> {
        let mut valid = ValidAddresses::default();

        for address in self.addresses() {
            // Reference for the legacy error code:
            // <https://github.com/zcash/zcash/blob/99ad6fdc3a549ab510422820eea5e5ce9f60a5fd/src/rpc/misc.cpp#L783-L784>
            match address.parse::<Address>() {
                Ok(address) => {
                    valid.transparent.insert(address);
                }
                Err(error) => match parse_pq_address(address, network) {
                    Some(pq_address) => {
                        if let Some(lock) = pq_address?.lock() {
                            valid.pq.insert(lock);
                        }
                    }
                    None => {
                        return Err(error).map_error(server::error::LegacyCode::InvalidAddressOrKey)
                    }
                },
            }
        }

        Ok(valid)
    }

    /// Returns string-encoded Zcash addresses in the type implementing this trait.
    fn addresses(&self) -> &[String];
}

impl ValidateAddresses for GetAddressBalanceRequest {
    fn addresses(&self) -> &[String] {
        &self.addresses
    }
}

impl GetAddressBalanceRequest {
    /// Creates a new [`GetAddressBalanceRequest`] from a vector.
    pub fn new(addresses: Vec<String>) -> GetAddressBalanceRequest {
        GetAddressBalanceRequest { addresses }
    }
}

/// The transparent balance of a set of addresses.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    Eq,
    PartialEq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    CopyGetters,
    new,
)]
pub struct GetAddressBalanceResponse {
    /// The total transparent balance.
    #[getset(get_copy = "pub")]
    balance: u64,
    /// The total received balance, including change.
    #[getset(get_copy = "pub")]
    pub received: u64,
}

/// Parameters of [`RpcServer::get_address_utxos`] RPC method.
#[derive(
    Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize, Getters, CopyGetters, new,
)]
#[serde(from = "DGetAddressUtxosRequest")]
pub struct GetAddressUtxosRequest {
    /// A list of addresses to get transactions from.
    #[getset(get = "pub")]
    addresses: Vec<String>,
    /// The height to start looking for transactions.
    #[serde(default)]
    #[serde(rename = "chainInfo")]
    #[getset(get_copy = "pub")]
    chain_info: bool,
}

impl From<DGetAddressUtxosRequest> for GetAddressUtxosRequest {
    fn from(request: DGetAddressUtxosRequest) -> Self {
        match request {
            DGetAddressUtxosRequest::Single(addr) => GetAddressUtxosRequest {
                addresses: vec![addr],
                chain_info: false,
            },
            DGetAddressUtxosRequest::Object {
                addresses,
                chain_info,
            } => GetAddressUtxosRequest {
                addresses,
                chain_info,
            },
        }
    }
}

/// An intermediate type used to deserialize [`GetAddressUtxosRequest`].
#[derive(Debug, serde::Deserialize)]
#[serde(untagged)]
enum DGetAddressUtxosRequest {
    /// A single address string.
    Single(String),
    /// A full request object with address list and chainInfo flag.
    Object {
        /// A list of addresses to get transactions from.
        addresses: Vec<String>,
        /// The height to start looking for transactions.
        #[serde(default)]
        #[serde(rename = "chainInfo")]
        chain_info: bool,
    },
}

impl ValidateAddresses for GetAddressUtxosRequest {
    fn addresses(&self) -> &[String] {
        &self.addresses
    }
}

/// A hex-encoded [`ConsensusBranchId`] string.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
pub struct ConsensusBranchIdHex(#[serde(with = "hex")] ConsensusBranchId);

impl ConsensusBranchIdHex {
    /// Returns a new instance of ['ConsensusBranchIdHex'].
    pub fn new(consensus_branch_id: u32) -> Self {
        ConsensusBranchIdHex(consensus_branch_id.into())
    }

    /// Returns the value of the ['ConsensusBranchId'].
    pub fn inner(&self) -> u32 {
        self.0.into()
    }
}

/// Information about [`NetworkUpgrade`] activation.
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NetworkUpgradeInfo {
    /// Name of upgrade, string.
    ///
    /// Ignored by lightwalletd, but useful for debugging.
    name: NetworkUpgrade,

    /// Block height of activation, numeric.
    #[serde(rename = "activationheight")]
    activation_height: Height,

    /// Status of upgrade, string.
    status: NetworkUpgradeStatus,
}

impl NetworkUpgradeInfo {
    /// Constructs [`NetworkUpgradeInfo`] from its constituent parts.
    pub fn from_parts(
        name: NetworkUpgrade,
        activation_height: Height,
        status: NetworkUpgradeStatus,
    ) -> Self {
        Self {
            name,
            activation_height,
            status,
        }
    }

    /// Returns the contents of ['NetworkUpgradeInfo'].
    pub fn into_parts(self) -> (NetworkUpgrade, Height, NetworkUpgradeStatus) {
        (self.name, self.activation_height, self.status)
    }
}

/// The activation status of a [`NetworkUpgrade`].
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum NetworkUpgradeStatus {
    /// The network upgrade is currently active.
    ///
    /// Includes all network upgrades that have previously activated,
    /// even if they are not the most recent network upgrade.
    #[serde(rename = "active")]
    Active,

    /// The network upgrade does not have an activation height.
    #[serde(rename = "disabled")]
    Disabled,

    /// The network upgrade has an activation height, but we haven't reached it yet.
    #[serde(rename = "pending")]
    Pending,
}

/// The [`ConsensusBranchId`]s for the tip and the next block.
///
/// These branch IDs are different when the next block is a network upgrade activation block.
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TipConsensusBranch {
    /// Branch ID used to validate the current chain tip, big-endian, hex-encoded.
    #[serde(rename = "chaintip")]
    chain_tip: ConsensusBranchIdHex,

    /// Branch ID used to validate the next block, big-endian, hex-encoded.
    #[serde(rename = "nextblock")]
    next_block: ConsensusBranchIdHex,
}

impl TipConsensusBranch {
    /// Constructs [`TipConsensusBranch`] from its constituent parts.
    pub fn from_parts(chain_tip: u32, next_block: u32) -> Self {
        Self {
            chain_tip: ConsensusBranchIdHex::new(chain_tip),
            next_block: ConsensusBranchIdHex::new(next_block),
        }
    }

    /// Returns the contents of ['TipConsensusBranch'].
    pub fn into_parts(self) -> (u32, u32) {
        (self.chain_tip.inner(), self.next_block.inner())
    }
}

/// Response to a `sendrawtransaction` RPC request.
///
/// Contains the hex-encoded hash of the sent transaction.
///
/// See the notes for the [`RpcServer::send_raw_transaction` method].
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SendRawTransactionResponse(#[serde(with = "hex")] transaction::Hash);

impl Default for SendRawTransactionResponse {
    fn default() -> Self {
        Self(transaction::Hash::from([0; 32]))
    }
}

impl SendRawTransactionResponse {
    /// Constructs a new [`SendRawTransactionResponse`].
    pub fn new(hash: transaction::Hash) -> Self {
        SendRawTransactionResponse(hash)
    }

    /// Returns the contents of [`SendRawTransactionResponse`].
    pub fn hash(&self) -> transaction::Hash {
        self.0
    }
}

/// Response to a `getblock` RPC request.
///
/// See the notes for the [`RpcServer::get_block`] method.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum GetBlockResponse {
    /// The request block, hex-encoded.
    Raw(#[serde(with = "hex_data")] SerializedBlock),
    /// The block object.
    Object(Box<BlockObject>),
}

impl Default for GetBlockResponse {
    fn default() -> Self {
        GetBlockResponse::Object(Box::new(BlockObject {
            hash: block::Hash([0; 32]),
            confirmations: 0,
            height: None,
            time: None,
            n_tx: 0,
            tx: Vec::new(),
            trees: GetBlockTrees::default(),
            size: None,
            version: None,
            merkle_root: None,
            block_commitments: None,
            final_sapling_root: None,
            final_orchard_root: None,
            nonce: None,
            bits: None,
            difficulty: None,
            chain_supply: None,
            value_pools: None,
            nsm_value_balance: None,
            previous_block_hash: None,
            next_block_hash: None,
            solution: None,
        }))
    }
}

/// A Block object returned by the `getblock` RPC request.
#[allow(clippy::too_many_arguments)]
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct BlockObject {
    /// The hash of the requested block.
    #[getset(get_copy = "pub")]
    #[serde(with = "hex")]
    hash: block::Hash,

    /// The number of confirmations of this block in the best chain,
    /// or -1 if it is not in the best chain.
    #[getset(get_copy = "pub")]
    confirmations: i64,

    /// The block size. TODO: fill it
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    size: Option<i64>,

    /// The height of the requested block.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    height: Option<Height>,

    /// The version field of the requested block.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    version: Option<u32>,

    /// The merkle root of the requested block.
    #[serde(default, with = "opthex", rename = "merkleroot")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    merkle_root: Option<block::merkle::Root>,

    /// The blockcommitments field of the requested block. Its interpretation changes
    /// depending on the network and height.
    #[serde(default, with = "opthex", rename = "blockcommitments")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    block_commitments: Option<[u8; 32]>,

    // `authdataroot` would be here. Undocumented. TODO: decide if we want to support it
    //
    /// The root of the Sapling commitment tree after applying this block.
    #[serde(default, with = "opthex", rename = "finalsaplingroot")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    final_sapling_root: Option<[u8; 32]>,

    /// The root of the Orchard commitment tree after applying this block.
    #[serde(default, with = "opthex", rename = "finalorchardroot")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    final_orchard_root: Option<[u8; 32]>,

    // `chainhistoryroot` would be here. Undocumented. TODO: decide if we want to support it
    //
    /// The number of transactions in this block.
    #[serde(rename = "nTx")]
    #[getset(get_copy = "pub")]
    n_tx: usize,

    /// List of transactions in block order, hex-encoded if verbosity=1 or
    /// as objects if verbosity=2.
    #[getset(get = "pub")]
    tx: Vec<GetBlockTransaction>,

    /// The height of the requested block.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    time: Option<i64>,

    /// The nonce of the requested block header.
    #[serde(default, with = "opthex")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    nonce: Option<[u8; 32]>,

    /// The Equihash solution in the requested block header.
    /// Note: presence of this field in getblock is not documented in zcashd.
    #[serde(default, with = "opthex")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    solution: Option<Solution>,

    /// The difficulty threshold of the requested block header displayed in compact form.
    #[serde(default, with = "opthex")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    bits: Option<CompactDifficulty>,

    /// Floating point number that represents the difficulty limit for this block as a multiple
    /// of the minimum difficulty for the network.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    difficulty: Option<f64>,

    // `chainwork` would be here, but we don't plan on supporting it
    // `anchor` would be here. Not planned to be supported.
    //
    /// Chain supply balance
    #[serde(rename = "chainSupply")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    chain_supply: Option<GetBlockchainInfoBalance>,

    /// Value pool balances
    #[serde(rename = "valuePools")]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_blockchain_value_pool_balances"
    )]
    #[getset(get = "pub")]
    value_pools: Option<BlockchainValuePoolBalances>,

    /// The NSM value balance after this block and the block's change to it, in the same shape
    /// as a `valuePools` entry.
    #[serde(
        rename = "nsmValueBalance",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[getset(get = "pub")]
    nsm_value_balance: Option<GetBlockchainInfoBalance>,

    /// Information about the note commitment trees.
    #[getset(get_copy = "pub")]
    trees: GetBlockTrees,

    /// The previous block hash of the requested block header.
    #[serde(rename = "previousblockhash", skip_serializing_if = "Option::is_none")]
    #[serde(default, with = "opthex")]
    #[getset(get_copy = "pub")]
    previous_block_hash: Option<block::Hash>,

    /// The next block hash after the requested block header.
    #[serde(rename = "nextblockhash", skip_serializing_if = "Option::is_none")]
    #[serde(default, with = "opthex")]
    #[getset(get_copy = "pub")]
    next_block_hash: Option<block::Hash>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
/// The transaction list in a `getblock` call. Can be a list of transaction
/// IDs or the full transaction details depending on verbosity.
pub enum GetBlockTransaction {
    /// The transaction hash, hex-encoded.
    Hash(#[serde(with = "hex")] transaction::Hash),
    /// The block object.
    Object(Box<TransactionObject>),
}

/// Response to a `getblockheader` RPC request.
///
/// See the notes for the [`RpcServer::get_block_header`] method.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum GetBlockHeaderResponse {
    /// The request block header, hex-encoded.
    Raw(hex_data::HexData),

    /// The block header object.
    Object(Box<BlockHeaderObject>),
}

#[allow(clippy::too_many_arguments)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, CopyGetters, new)]
/// Verbose response to a `getblockheader` RPC request.
///
/// See the notes for the [`RpcServer::get_block_header`] method.
pub struct BlockHeaderObject {
    /// The hash of the requested block.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    hash: block::Hash,

    /// The number of confirmations of this block in the best chain,
    /// or -1 if it is not in the best chain.
    #[getset(get_copy = "pub")]
    confirmations: i64,

    /// The height of the requested block.
    #[getset(get_copy = "pub")]
    height: Height,

    /// The version field of the requested block.
    #[getset(get_copy = "pub")]
    version: u32,

    /// The merkle root of the requesteed block.
    #[serde(with = "hex", rename = "merkleroot")]
    #[getset(get_copy = "pub")]
    merkle_root: block::merkle::Root,

    /// The blockcommitments field of the requested block. Its interpretation changes
    /// depending on the network and height.
    #[serde(with = "hex", rename = "blockcommitments")]
    #[getset(get_copy = "pub")]
    block_commitments: [u8; 32],

    /// The root of the Sapling commitment tree after applying this block.
    #[serde(with = "hex", rename = "finalsaplingroot")]
    #[getset(get_copy = "pub")]
    final_sapling_root: [u8; 32],

    /// The number of Sapling notes in the Sapling note commitment tree
    /// after applying this block. Used by the `getblock` RPC method.
    #[serde(skip)]
    #[getset(get_copy = "pub")]
    sapling_tree_size: u64,

    /// The block time of the requested block header in non-leap seconds since Jan 1 1970 GMT.
    #[getset(get_copy = "pub")]
    time: i64,

    /// The nonce of the requested block header.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    nonce: [u8; 32],

    /// The Equihash solution in the requested block header.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    solution: Solution,

    /// The difficulty threshold of the requested block header displayed in compact form.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    bits: CompactDifficulty,

    /// Floating point number that represents the difficulty limit for this block as a multiple
    /// of the minimum difficulty for the network.
    #[getset(get_copy = "pub")]
    difficulty: f64,

    /// The previous block hash of the requested block header.
    #[serde(rename = "previousblockhash")]
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    previous_block_hash: block::Hash,

    /// The next block hash after the requested block header.
    #[serde(rename = "nextblockhash", skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    #[serde(default, with = "opthex")]
    next_block_hash: Option<block::Hash>,
}

impl Default for GetBlockHeaderResponse {
    fn default() -> Self {
        GetBlockHeaderResponse::Object(Box::default())
    }
}

impl Default for BlockHeaderObject {
    fn default() -> Self {
        let difficulty: ExpandedDifficulty = zakura_chain::work::difficulty::U256::one().into();

        BlockHeaderObject {
            hash: block::Hash([0; 32]),
            confirmations: 0,
            height: Height::MIN,
            version: 4,
            merkle_root: block::merkle::Root([0; 32]),
            block_commitments: Default::default(),
            final_sapling_root: Default::default(),
            sapling_tree_size: Default::default(),
            time: 0,
            nonce: [0; 32],
            solution: Solution::for_proposal(),
            bits: difficulty.to_compact(),
            difficulty: 1.0,
            previous_block_hash: block::Hash([0; 32]),
            next_block_hash: Some(block::Hash([0; 32])),
        }
    }
}

/// Response to a `getbestblockhash` and `getblockhash` RPC request.
///
/// Contains the hex-encoded hash of the requested block.
///
/// Also see the notes for the [`RpcServer::get_best_block_hash`] and `get_block_hash` methods.
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(transparent)]
pub struct GetBlockHashResponse(#[serde(with = "hex")] pub(crate) block::Hash);

impl GetBlockHashResponse {
    /// Constructs a new [`GetBlockHashResponse`] from a block hash.
    pub fn new(hash: block::Hash) -> Self {
        GetBlockHashResponse(hash)
    }

    /// Returns the contents of [`GetBlockHashResponse`].
    pub fn hash(&self) -> block::Hash {
        self.0
    }
}

/// A block hash used by this crate that encodes as hex by default.
pub type Hash = GetBlockHashResponse;

/// Response to a `getbestblockheightandhash` RPC request.
#[derive(
    Copy, Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize, CopyGetters, new,
)]
pub struct GetBlockHeightAndHashResponse {
    /// The best chain tip block height
    #[getset(get_copy = "pub")]
    height: block::Height,
    /// The best chain tip block hash
    #[getset(get_copy = "pub")]
    hash: block::Hash,
}

impl Default for GetBlockHeightAndHashResponse {
    fn default() -> Self {
        Self {
            height: block::Height::MIN,
            hash: block::Hash([0; 32]),
        }
    }
}

impl Default for GetBlockHashResponse {
    fn default() -> Self {
        GetBlockHashResponse(block::Hash([0; 32]))
    }
}

/// Response to a `getrawtransaction` RPC request.
///
/// See the notes for the [`RpcServer::get_raw_transaction` method].
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum GetRawTransactionResponse {
    /// The raw transaction, encoded as hex bytes.
    Raw(#[serde(with = "hex_data")] SerializedTransaction),
    /// The transaction object.
    Object(Box<TransactionObject>),
}

impl Default for GetRawTransactionResponse {
    fn default() -> Self {
        Self::Object(Box::default())
    }
}

/// Response to a `getaddressutxos` RPC request.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum GetAddressUtxosResponse {
    /// Response when `chainInfo` is false or not provided.
    Utxos(Vec<Utxo>),
    /// Response when `chainInfo` is true.
    UtxosAndChainInfo(GetAddressUtxosResponseObject),
}

/// Response to a `getaddressutxos` RPC request, when `chainInfo` is true.
#[derive(
    Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct GetAddressUtxosResponseObject {
    /// The unspent transparent outputs.
    #[getset(get = "pub")]
    utxos: Vec<Utxo>,
    /// The best chain tip hash when these outputs were queried.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    hash: block::Hash,
    /// The best chain tip height when these outputs were queried.
    #[getset(get_copy = "pub")]
    height: block::Height,
}

/// The address of a UTXO returned by the `getaddressutxos` RPC request.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum UtxoAddress {
    /// A transparent address, base58check or TEX encoded.
    Transparent(transparent::Address),
    /// A post-quantum (PQ) address: the canonical Revision 2 `tu` Unified Address of its lock.
    Pq(transparent::PqAddress),
}

impl From<transparent::Address> for UtxoAddress {
    fn from(address: transparent::Address) -> Self {
        Self::Transparent(address)
    }
}

/// A UTXO returned by the `getaddressutxos` RPC request.
///
/// See the notes for the [`RpcServer::get_address_utxos` method].
#[derive(
    Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct Utxo {
    /// The address: a transparent address, or a PQ address for a PQ coin
    #[getset(get = "pub")]
    #[new(into)]
    address: UtxoAddress,

    /// The output txid, in big-endian order, hex-encoded
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    txid: transaction::Hash,

    /// The transparent output index, numeric
    #[serde(rename = "outputIndex")]
    #[getset(get_copy = "pub")]
    output_index: OutputIndex,

    /// The transparent output script, hex encoded. A PQ coin has no script, so its script is
    /// empty.
    #[serde(with = "hex")]
    #[getset(get = "pub")]
    script: transparent::Script,

    /// The amount of zatoshis in the transparent output
    #[getset(get_copy = "pub")]
    satoshis: u64,

    /// The block height, numeric.
    ///
    /// We put this field last, to match the zcashd order.
    #[getset(get_copy = "pub")]
    height: Height,
}

impl Default for Utxo {
    fn default() -> Self {
        Self {
            address: transparent::Address::from_pub_key_hash(
                zakura_chain::parameters::NetworkKind::default(),
                [0u8; 20],
            )
            .into(),
            txid: transaction::Hash::from([0; 32]),
            output_index: OutputIndex::from_u64(0),
            script: transparent::Script::new(&[0u8; 10]),
            satoshis: u64::default(),
            height: Height(0),
        }
    }
}

impl Utxo {
    /// Returns the contents of [`Utxo`].
    pub fn into_parts(
        &self,
    ) -> (
        UtxoAddress,
        transaction::Hash,
        OutputIndex,
        transparent::Script,
        u64,
        Height,
    ) {
        (
            self.address,
            self.txid,
            self.output_index,
            self.script.clone(),
            self.satoshis,
            self.height,
        )
    }
}

/// Parameters of [`RpcServer::get_address_tx_ids`] RPC method.
///
/// See [`RpcServer::get_address_tx_ids`] for more details.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize, Getters, new)]
#[serde(from = "DGetAddressTxIdsRequest")]
pub struct GetAddressTxIdsRequest {
    /// A list of addresses. The RPC method will get transactions IDs that sent or received
    /// funds to or from these addresses.
    #[getset(get = "pub")]
    addresses: Vec<String>,
    /// The height to start looking for transactions.
    #[getset(get = "pub")]
    start: Option<u32>,
    /// The height to end looking for transactions.
    #[getset(get = "pub")]
    end: Option<u32>,
}

impl GetAddressTxIdsRequest {
    /// Returns the contents of [`GetAddressTxIdsRequest`].
    pub fn into_parts(&self) -> (Vec<String>, u32, u32) {
        (
            self.addresses.clone(),
            self.start.unwrap_or(0),
            self.end.unwrap_or(0),
        )
    }
}

impl From<DGetAddressTxIdsRequest> for GetAddressTxIdsRequest {
    fn from(request: DGetAddressTxIdsRequest) -> Self {
        match request {
            DGetAddressTxIdsRequest::Single(addr) => GetAddressTxIdsRequest {
                addresses: vec![addr],
                start: None,
                end: None,
            },
            DGetAddressTxIdsRequest::Object {
                addresses,
                start,
                end,
            } => GetAddressTxIdsRequest {
                addresses,
                start,
                end,
            },
        }
    }
}

/// An intermediate type used to deserialize [`GetAddressTxIdsRequest`].
#[derive(Debug, serde::Deserialize)]
#[serde(untagged)]
enum DGetAddressTxIdsRequest {
    /// A single address string.
    Single(String),
    /// A full request object with address list and optional height range.
    Object {
        /// A list of addresses to get transactions from.
        addresses: Vec<String>,
        /// The height to start looking for transactions.
        start: Option<u32>,
        /// The height to end looking for transactions.
        end: Option<u32>,
    },
}

impl ValidateAddresses for GetAddressTxIdsRequest {
    fn addresses(&self) -> &[String] {
        &self.addresses
    }
}

/// Information about note commitment trees if any.
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct GetBlockTrees {
    #[serde(default, skip_serializing_if = "SaplingTrees::is_empty")]
    sapling: SaplingTrees,
    #[serde(default, skip_serializing_if = "OrchardTrees::is_empty")]
    orchard: OrchardTrees,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ironwood: Option<IronwoodTrees>,
}

impl Default for GetBlockTrees {
    fn default() -> Self {
        GetBlockTrees {
            sapling: SaplingTrees { size: 0 },
            orchard: OrchardTrees { size: 0 },
            ironwood: None,
        }
    }
}

impl GetBlockTrees {
    /// Constructs a new instance of ['GetBlockTrees'].
    pub fn new(sapling: u64, orchard: u64, ironwood: Option<u64>) -> Self {
        GetBlockTrees {
            sapling: SaplingTrees { size: sapling },
            orchard: OrchardTrees { size: orchard },
            ironwood: ironwood.map(|size| IronwoodTrees { size }),
        }
    }

    /// Returns sapling data held by ['GetBlockTrees'].
    pub fn sapling(self) -> u64 {
        self.sapling.size
    }

    /// Returns orchard data held by ['GetBlockTrees'].
    pub fn orchard(self) -> u64 {
        self.orchard.size
    }

    /// Returns ironwood data held by ['GetBlockTrees'].
    pub fn ironwood(self) -> Option<u64> {
        self.ironwood.map(|ironwood| ironwood.size)
    }
}

/// Sapling note commitment tree information.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct SaplingTrees {
    size: u64,
}

impl SaplingTrees {
    fn is_empty(&self) -> bool {
        self.size == 0
    }
}

/// Orchard note commitment tree information.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct OrchardTrees {
    size: u64,
}

impl OrchardTrees {
    fn is_empty(&self) -> bool {
        self.size == 0
    }
}

/// Ironwood note commitment tree information.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct IronwoodTrees {
    size: u64,
}

/// Build a valid height range from the given optional start and end numbers.
///
/// # Parameters
///
/// - `start`: Optional starting height. If not provided, defaults to 0.
/// - `end`: Optional ending height. A value of 0 or absence of a value indicates to use `chain_height`.
/// - `chain_height`: The maximum permissible height.
///
/// # Returns
///
/// A `RangeInclusive<Height>` from the clamped start to the clamped end.
///
/// # Errors
///
/// Returns an error if the computed start is greater than the computed end.
fn build_height_range(
    start: Option<u32>,
    end: Option<u32>,
    chain_height: Height,
) -> Result<RangeInclusive<Height>> {
    // Convert optional values to Height, using 0 (as Height(0)) when missing.
    // If start is above chain_height, clamp it to chain_height.
    let start = Height(start.unwrap_or(0)).min(chain_height);

    // For `end`, treat a zero value or missing value as `chain_height`:
    let end = match end {
        Some(0) | None => chain_height,
        Some(val) => Height(val).min(chain_height),
    };

    if start > end {
        return Err(ErrorObject::new(
            ErrorCode::InvalidParams,
            format!("start {start:?} must be less than or equal to end {end:?}"),
        ));
    }

    Ok(start..=end)
}

/// Given a potentially negative index, find the corresponding `Height`.
///
/// This function is used to parse the integer index argument of `get_block_hash`.
/// This is based on zcashd's implementation:
/// <https://github.com/zcash/zcash/blob/c267c3ee26510a974554f227d40a89e3ceb5bb4d/src/rpc/blockchain.cpp#L589-L618>
//
// TODO: also use this function in `get_block` and `z_get_treestate`
pub fn height_from_signed_int(index: i32, tip_height: Height) -> Result<Height> {
    if index >= 0 {
        let height = index
            .try_into()
            .map_err(|_| ErrorObject::new(ErrorCode::InvalidParams, "Index conversion failed"))?;
        if height > tip_height.0 {
            return Err(ErrorObject::new(
                ErrorCode::InvalidParams,
                "Provided index is greater than the current tip",
            ));
        }
        Ok(Height(height))
    } else {
        // `index + 1` can't overflow, because `index` is always negative here.
        let height = i32::try_from(tip_height.0)
            .map_err(|_| {
                ErrorObject::new(ErrorCode::InvalidParams, "Tip height conversion failed")
            })?
            .checked_add(index + 1);

        let sanitized_height = match height {
            None => {
                return Err(ErrorObject::new(
                    ErrorCode::InvalidParams,
                    "Provided index is not valid",
                ));
            }
            Some(h) => {
                if h < 0 {
                    return Err(ErrorObject::new(
                        ErrorCode::InvalidParams,
                        "Provided negative index ends up with a negative height",
                    ));
                }
                let h: u32 = h.try_into().map_err(|_| {
                    ErrorObject::new(ErrorCode::InvalidParams, "Height conversion failed")
                })?;
                if h > tip_height.0 {
                    return Err(ErrorObject::new(
                        ErrorCode::InvalidParams,
                        "Provided index is greater than the current tip",
                    ));
                }

                h
            }
        };

        Ok(Height(sanitized_height))
    }
}

/// A helper module to serialize and deserialize `Option<T: ToHex>` as a hex string.
pub mod opthex {
    use hex::{FromHex, ToHex};
    use serde::{de, Deserialize, Deserializer, Serializer};

    #[allow(missing_docs)]
    pub fn serialize<S, T>(data: &Option<T>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
        T: ToHex,
    {
        match data {
            Some(data) => {
                let s = data.encode_hex::<String>();
                serializer.serialize_str(&s)
            }
            None => serializer.serialize_none(),
        }
    }

    #[allow(missing_docs)]
    pub fn deserialize<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
    where
        D: Deserializer<'de>,
        T: FromHex,
    {
        let opt = Option::<String>::deserialize(deserializer)?;
        match opt {
            Some(s) => T::from_hex(&s)
                .map(Some)
                .map_err(|_e| de::Error::custom("failed to convert hex string")),
            None => Ok(None),
        }
    }
}

/// A helper module to serialize and deserialize `[u8; N]` as a hex string.
pub mod arrayhex {
    use serde::{Deserializer, Serializer};
    use std::fmt;

    #[allow(missing_docs)]
    pub fn serialize<S, const N: usize>(data: &[u8; N], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        super::hex_data::serialize(data, serializer)
    }

    #[allow(missing_docs)]
    pub fn deserialize<'de, D, const N: usize>(deserializer: D) -> Result<[u8; N], D::Error>
    where
        D: Deserializer<'de>,
    {
        struct HexArrayVisitor<const N: usize>;

        impl<const N: usize> serde::de::Visitor<'_> for HexArrayVisitor<N> {
            type Value = [u8; N];

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                write!(formatter, "a hex string representing exactly {N} bytes")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                let vec = hex::decode(v).map_err(E::custom)?;
                vec.clone().try_into().map_err(|_| {
                    E::invalid_length(vec.len(), &format!("expected {N} bytes").as_str())
                })
            }
        }

        deserializer.deserialize_str(HexArrayVisitor::<N>)
    }
}

/// Returns the proof-of-work difficulty as a multiple of the minimum difficulty.
pub async fn chain_tip_difficulty<State>(
    network: Network,
    mut state: State,
    should_use_default: bool,
) -> Result<f64>
where
    State: ReadStateService,
{
    let request = ReadRequest::ChainInfo;

    // # TODO
    // - add a separate request like BestChainNextMedianTimePast, but skipping the
    //   consistency check, because any block's difficulty is ok for display
    // - return 1.0 for a "not enough blocks in the state" error, like `zcashd`:
    // <https://github.com/zcash/zcash/blob/7b28054e8b46eb46a9589d0bdc8e29f9fa1dc82d/src/rpc/blockchain.cpp#L40-L41>
    let response = state
        .ready()
        .and_then(|service| service.call(request))
        .await;

    let response = match (should_use_default, response) {
        (_, Ok(res)) => res,
        (true, Err(_)) => {
            return Ok((U256::from(network.target_difficulty_limit()) >> 128).as_u128() as f64);
        }
        (false, Err(error)) => return Err(error).map_error(0),
    };

    let chain_info = match response {
        ReadResponse::ChainInfo(info) => info,
        _ => unreachable!("unmatched response to a chain info request"),
    };

    // This RPC is typically used for display purposes, so it is not consensus-critical.
    // But it uses the difficulty consensus rules for its calculations.
    //
    // Consensus:
    // https://zips.z.cash/protocol/protocol.pdf#nbits
    //
    // The zcashd implementation performs to_expanded() on f64,
    // and then does an inverse division:
    // https://github.com/zcash/zcash/blob/d6e2fada844373a8554ee085418e68de4b593a6c/src/rpc/blockchain.cpp#L46-L73
    //
    // But in Zebra we divide the high 128 bits of each expanded difficulty. This gives
    // a similar result, because the lower 128 bits are insignificant after conversion
    // to `f64` with a 53-bit mantissa.
    //
    // `pow_limit >> 128 / difficulty >> 128` is the same as the work calculation
    // `(2^256 / pow_limit) / (2^256 / difficulty)`, but it's a bit more accurate.
    //
    // To simplify the calculation, we don't scale for leading zeroes. (Bitcoin's
    // difficulty currently uses 68 bits, so even it would still have full precision
    // using this calculation.)

    // Get expanded difficulties (256 bits), these are the inverse of the work
    let pow_limit: U256 = network.target_difficulty_limit().into();
    let Some(difficulty) = chain_info.expected_difficulty.to_expanded() else {
        return Ok(0.0);
    };

    // Shift out the lower 128 bits (256 bits, but the top 128 are all zeroes)
    let pow_limit = pow_limit >> 128;
    let difficulty = U256::from(difficulty) >> 128;

    // Convert to u128 then f64.
    // We could also convert U256 to String, then parse as f64, but that's slower.
    let pow_limit = pow_limit.as_u128() as f64;
    let difficulty = difficulty.as_u128() as f64;

    // Invert the division to give approximately: `work(difficulty) / work(pow_limit)`
    Ok(pow_limit / difficulty)
}

/// Commands for the `addnode` RPC method.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum AddNodeCommand {
    /// Add a node to the address book.
    #[serde(rename = "add")]
    Add,
}

/// Response to a `gettxout` RPC request.
///
/// See the notes for the [`RpcServer::get_tx_out` method].
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct GetTxOutResponse(Option<types::transaction::OutputObject>);

mod submission_lifecycle;
pub(crate) mod trusted_block;
mod unspendable_input;

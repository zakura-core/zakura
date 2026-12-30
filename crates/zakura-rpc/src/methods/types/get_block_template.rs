//! Types and functions for the `getblocktemplate` RPC.

mod miner_address;

pub mod constants;
pub mod parameters;
pub mod proposal;
pub mod zip317;

#[cfg(test)]
mod tests;

pub(crate) mod prepared_candidates;
pub(crate) mod trace;
use prepared_candidates::PreparedCandidateResolver;

use std::{
    collections::{HashSet, VecDeque},
    fmt::{self},
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::server::jsonrpc::RpcResult;
use crate::server::jsonrpc::{ErrorCode, ErrorObject};
use derive_new::new;
use getset::{CopyGetters, Getters};
use rand_10::Rng;
use tokio::sync::{mpsc, watch, Semaphore};
use tower::{Service, ServiceExt};
use zcash_protocol::memo::MemoBytes;

use zakura_chain::{
    amount::{self, Amount, NonNegative},
    block::{
        self, Block, ChainHistoryBlockTxAuthCommitmentHash, MAX_BLOCK_BYTES, ZCASH_BLOCK_VERSION,
    },
    chain_sync_status::ChainSyncStatus,
    chain_tip::ChainTip,
    miner_mesh::MinerMeshCommitment,
    parameters::{
        subsidy::{is_zip234_active, parent_nsm_value_balance},
        Network, ShieldedPoolFreezes,
    },
    serialization::DateTime32,
    transaction::VerifiedUnminedTx,
    work::difficulty::{CompactDifficulty, ExpandedDifficulty},
};
use zcash_script::{opcode::PushValue, pv::push_value};
// Required for trait method `.bytes_in_display_order()` used indirectly in Debug impl
#[allow(unused_imports)]
use zakura_chain::serialization::BytesInDisplayOrder;

use zakura_consensus::{
    error::TransactionError, router::service_trait::BlockVerifierService, MAX_BLOCK_SIGOPS,
};
use zakura_node_services::mempool::{self, TransactionDependencies};
use zakura_state::GetBlockTemplateChainInfo;

use crate::{
    config::{
        self,
        mining::{ZAKURA_COINBASE_MARKER, ZAKURA_COINBASE_SEPARATOR},
    },
    methods::types::{
        default_roots::DefaultRoots,
        long_poll::LongPollId,
        transaction::{coinbase_needs_proof, TransactionTemplate},
    },
    server::error::{LegacyCode, MapError},
    EarlyMinedBlock, EarlyMinedBlockChannel, PendingBlockRegistry,
};

use constants::{
    CAPABILITIES_FIELD, MAX_TIME_SINCE_CHAIN_TIP, MUTABLE_FIELD, NONCE_RANGE_FIELD,
    NOT_SYNCED_ERROR_CODE,
};
pub use miner_address::MinerAddress;
pub use parameters::{
    GetBlockTemplateCapability, GetBlockTemplateParameters, GetBlockTemplateRequestMode,
};
pub use proposal::{BlockProposalResponse, BlockTemplateTimeSource};

/// How many rejected work IDs one parent retains before the server stops trusting any of its
/// templates and falls back for the rest of that parent.
const MAX_REJECTED_WORK_IDS: usize = 64;

/// How many validated work IDs one parent retains. The oldest is forgotten first, so a miner
/// holding very old work loses its withdrawal exemption rather than growing this queue.
const MAX_PREPARED_WORK_IDS: usize = 64;

/// Proof construction can itself use multiple cores. Admit one build across RPC clones.
const MAX_TEMPLATE_BUILDS: usize = 1;
/// Bound admission waits without cancelling an already running proof.
const TEMPLATE_BUILD_WAIT: Duration = Duration::from_secs(30);

/// The work a template build does, which decides where it runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TemplateBuildWork {
    /// No proof is created, so the build takes well under a millisecond and runs where it
    /// was asked for.
    ///
    /// Handing so short a build to another thread costs more than the build: the thread has
    /// to be found and scheduled while the node is busy with the block that prompted the
    /// template.
    ProofFree,

    /// A proof is created for a shielded miner reward, which takes seconds, so the build runs
    /// on a blocking thread.
    Proof,
}

impl TemplateBuildWork {
    /// Returns the work of a build that creates the coinbase at `height` for this miner.
    pub(crate) fn for_coinbase(
        net: &Network,
        height: block::Height,
        miner_params: &MinerParams,
    ) -> Self {
        if coinbase_needs_proof(net, height, miner_params) {
            Self::Proof
        } else {
            Self::ProofFree
        }
    }
}

/// Rejections for the current template parent. Overflow fails closed until the tip changes.
#[derive(Clone, Debug, Default)]
pub(crate) struct TemplateRejections {
    pub(crate) parent: Option<block::Hash>,
    pub(crate) revision: u64,
    rejected: HashSet<String>,
    prepared: VecDeque<String>,
    pub(crate) saturated: bool,
}

impl TemplateRejections {
    pub(crate) fn set_parent(&mut self, parent: block::Hash) {
        if self.parent != Some(parent) {
            self.parent = Some(parent);
            self.rejected.clear();
            self.prepared.clear();
            self.saturated = false;
        }
    }

    pub(crate) fn reject(&mut self, parent: block::Hash, work_id: &str) -> bool {
        if self.parent != Some(parent) || self.contains(work_id) {
            return false;
        }
        if self.rejected.len() == MAX_REJECTED_WORK_IDS {
            self.saturated = true;
        } else {
            self.rejected.insert(work_id.to_owned());
        }
        self.revision = self
            .revision
            .checked_add(1)
            .expect("template revision cannot exhaust u64");
        true
    }

    pub(crate) fn contains(&self, work_id: &str) -> bool {
        self.saturated || self.rejected.contains(work_id)
    }

    pub(crate) fn needs_fallback(&self) -> bool {
        self.saturated || !self.rejected.is_empty()
    }

    /// Records that `work_id` passed validation on `parent`.
    ///
    /// Returns whether this withdrew any other work: the oldest prepared ID is forgotten when the
    /// queue is full, and during fallback losing that exemption withdraws it. Waiters observe
    /// withdrawal through the watch channel, so the caller must publish that change.
    pub(crate) fn mark_prepared(&mut self, parent: block::Hash, work_id: &str) -> bool {
        if self.parent != Some(parent) || self.prepared.iter().any(|id| id == work_id) {
            return false;
        }
        let evicted = if self.prepared.len() == MAX_PREPARED_WORK_IDS {
            self.prepared.pop_front().is_some()
        } else {
            false
        };
        self.prepared.push_back(work_id.to_owned());
        evicted && self.needs_fallback()
    }

    pub(crate) fn is_prepared(&self, work_id: &str) -> bool {
        self.prepared.iter().any(|id| id == work_id) && !self.contains(work_id)
    }

    pub(crate) fn withdrawn(&self, work_id: &str) -> bool {
        self.contains(work_id) || (self.needs_fallback() && !self.is_prepared(work_id))
    }
}

/// Coalesces speculative template preparation onto one worker with one pending template.
///
/// `running` admits exactly one preparation loop, and that loop does not take its next template
/// until the previous template's verification has actually finished, so at most one speculative
/// verification is ever in flight. Templates that arrive meanwhile replace `pending` rather than
/// queueing behind it: only the newest is worth preparing.
#[derive(Clone, Debug)]
struct TemplatePreparationQueue<T>(Arc<Mutex<TemplatePreparationState<T>>>);

#[derive(Debug)]
struct TemplatePreparationState<T> {
    running: bool,
    pending: Option<T>,
}

impl<T> Default for TemplatePreparationQueue<T> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(TemplatePreparationState {
            running: false,
            pending: None,
        })))
    }
}

impl<T> TemplatePreparationQueue<T> {
    /// Queues `template`, and returns it with the worker slot when no loop is running.
    fn enqueue(&self, template: T) -> Option<(T, PreparationWorker<T>)> {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.running {
            state.pending = Some(template);
            None
        } else {
            state.running = true;
            drop(state);
            Some((
                template,
                PreparationWorker {
                    queue: TemplatePreparationQueue(Arc::clone(&self.0)),
                    released: false,
                },
            ))
        }
    }

    fn next_or_finish(&self) -> Option<T> {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let next = state.pending.take();
        if next.is_none() {
            state.running = false;
        }
        next
    }
}

/// Holds the one speculative preparation slot for as long as its loop runs.
///
/// The loop must release the slot however it ends, including a `break` or a panic. Leaving
/// `running` set would stop every later template from ever being prepared, so the release is a
/// `Drop` rather than something each exit has to remember.
pub(crate) struct PreparationWorker<T> {
    queue: TemplatePreparationQueue<T>,
    released: bool,
}

impl<T> PreparationWorker<T> {
    /// Returns the newest queued template, releasing the slot when there is none.
    pub(crate) fn next(&mut self) -> Option<T> {
        let next = self.queue.next_or_finish();
        self.released = next.is_none();
        next
    }
}

impl<T> Drop for PreparationWorker<T> {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        let mut state = self
            .queue
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.pending = None;
        state.running = false;
    }
}

/// Whether speculative template preparation may start, and for which parent.
///
/// Speculative preparation runs full semantic verification on a template nobody submitted. The
/// task that waits for it can give up, but giving up does not stop the verification: dropping a
/// tower future leaves the work its request already dispatched running to completion. Starting
/// another preparation on the same parent would repeat the cost that just failed to finish within
/// its deadline, so one missed deadline stops speculation until the template parent changes.
///
/// This gates speculation only. Foreground template recovery and ordinary block submission still
/// validate normally while it is tripped.
#[derive(Clone, Debug, Default)]
pub(crate) struct SpeculationBreaker(Arc<Mutex<Option<block::Hash>>>);

impl SpeculationBreaker {
    /// Stops speculative preparation for `parent`, after one of its templates missed its deadline.
    pub(crate) fn trip(&self, parent: block::Hash) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(parent);
    }

    /// Whether speculative preparation may start for `parent`.
    ///
    /// A new parent is the recovery condition: the chain moved on, so the templates that timed
    /// out are gone and their cost says nothing about this one.
    pub(crate) fn allows(&self, parent: block::Hash) -> bool {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            != Some(parent)
    }
}

/// A server template waiting for proposal validation.
///
/// It holds the template's proposal block, which shares its transactions with the mempool, and
/// not the template, whose serialized transactions fill a block.
#[derive(Clone, Debug)]
pub(crate) struct QueuedTemplate {
    pub(crate) work_id: String,
    pub(crate) previous_block_hash: block::Hash,
    /// The proposal block, or `None` if the template cannot form one.
    pub(crate) block: Option<Arc<Block>>,
}

impl QueuedTemplate {
    /// Builds the proposal block of `template` on `network`.
    pub(crate) fn new(template: &BlockTemplateResponse, network: &Network) -> Self {
        Self {
            work_id: template.work_id.clone(),
            previous_block_hash: template.previous_block_hash,
            block: proposal::proposal_block_from_template(template, None, network)
                .ok()
                .map(Arc::new),
        }
    }
}

/// The most JSON bytes a [`TransactionTemplate`] takes beside its hex data: its field names, two
/// hashes and four small values.
const TRANSACTION_JSON_OVERHEAD: usize = 260;

/// Serializes a template's transactions, after reserving room for them in the response. Their hex
/// takes twice the size of the block.
fn serialize_transactions<S: serde::Serializer>(
    transactions: &[TransactionTemplate<amount::NonNegative>],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let json_size = transactions
        .iter()
        .map(|tx| 2 * tx.data.as_ref().len() + TRANSACTION_JSON_OVERHEAD)
        .sum();
    crate::server::jsonrpc::hint_response_capacity(json_size);
    serde::Serialize::serialize(transactions, serializer)
}

/// An alias to indicate that a usize value represents the depth of in-block dependencies of a
/// transaction.
///
/// See the `dependencies_depth()` function in [`zip317`] for more details.
#[cfg(test)]
type InBlockTxDependenciesDepth = usize;

/// A serialized `getblocktemplate` RPC response in template mode.
///
/// This is the output of the `getblocktemplate` RPC in the default 'template' mode. See
/// [`BlockProposalResponse`] for the output in 'proposal' mode.
#[allow(clippy::too_many_arguments)]
#[derive(Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new)]
pub struct BlockTemplateResponse {
    /// The getblocktemplate RPC capabilities supported by Zebra.
    ///
    /// Zakura accepts proposal, long-poll, and work-ID fields without requiring miners to declare
    /// those capabilities. Zakura does not support server lists.
    #[getset(get = "pub")]
    pub(crate) capabilities: Vec<String>,

    /// The version of the block format.
    /// Always 4 for new Zcash blocks.
    #[getset(get_copy = "pub")]
    pub(crate) version: u32,

    /// The hash of the previous block.
    #[serde(rename = "previousblockhash")]
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    pub(crate) previous_block_hash: block::Hash,

    /// The block commitment for the new block's header.
    ///
    /// Same as [`DefaultRoots::block_commitments_hash`], see that field for details.
    #[serde(rename = "blockcommitmentshash")]
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    pub(crate) block_commitments_hash: ChainHistoryBlockTxAuthCommitmentHash,

    /// Legacy backwards-compatibility header root field.
    ///
    /// Same as [`DefaultRoots::block_commitments_hash`], see that field for details.
    #[serde(rename = "lightclientroothash")]
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    pub(crate) light_client_root_hash: ChainHistoryBlockTxAuthCommitmentHash,

    /// Legacy backwards-compatibility header root field.
    ///
    /// Same as [`DefaultRoots::block_commitments_hash`], see that field for details.
    #[serde(rename = "finalsaplingroothash")]
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    pub(crate) final_sapling_root_hash: ChainHistoryBlockTxAuthCommitmentHash,

    /// The block header roots for the transactions in the block template.
    ///
    /// If the transactions in the block template are modified, these roots must be recalculated
    /// [according to the specification](https://zcash.github.io/rpc/getblocktemplate.html).
    #[serde(rename = "defaultroots")]
    #[getset(get = "pub")]
    pub(crate) default_roots: DefaultRoots,

    /// The non-coinbase transactions selected for this block template.
    #[serde(serialize_with = "serialize_transactions")]
    #[getset(get = "pub")]
    pub(crate) transactions: Vec<TransactionTemplate<amount::NonNegative>>,

    /// Non-coinbase transaction count for compact mining work.
    #[serde(
        rename = "worktxcount",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) work_tx_count: Option<usize>,

    /// Serialized non-coinbase bytes for compact mining work.
    #[serde(
        rename = "worktxbytes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) work_tx_bytes: Option<usize>,

    /// The coinbase transaction generated from `transactions` and `height`.
    #[serde(rename = "coinbasetxn")]
    #[getset(get = "pub")]
    pub(crate) coinbase_txn: TransactionTemplate<amount::NegativeOrZero>,

    /// An ID that represents the chain tip and mempool contents for this template.
    #[serde(rename = "longpollid")]
    #[getset(get_copy = "pub")]
    pub(crate) long_poll_id: LongPollId,

    /// The expected difficulty for the new block displayed in expanded form.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    pub(crate) target: ExpandedDifficulty,

    /// > For each block other than the genesis block, nTime MUST be strictly greater than
    /// > the median-time-past of that block.
    ///
    /// <https://zips.z.cash/protocol/protocol.pdf#blockheader>
    #[serde(rename = "mintime")]
    #[getset(get_copy = "pub")]
    pub(crate) min_time: DateTime32,

    /// Hardcoded list of block fields the miner is allowed to change.
    #[getset(get = "pub")]
    pub(crate) mutable: Vec<String>,

    /// A range of valid nonces that goes from `u32::MIN` to `u32::MAX`.
    #[serde(rename = "noncerange")]
    #[getset(get = "pub")]
    pub(crate) nonce_range: String,

    /// Max legacy signature operations in the block.
    #[serde(rename = "sigoplimit")]
    #[getset(get_copy = "pub")]
    pub(crate) sigop_limit: u32,

    /// Max block size in bytes
    #[serde(rename = "sizelimit")]
    #[getset(get_copy = "pub")]
    pub(crate) size_limit: u64,

    /// > the current time as seen by the server (recommended for block time).
    /// > note this is not necessarily the system clock, and must fall within the mintime/maxtime rules
    ///
    /// <https://en.bitcoin.it/wiki/BIP_0022#Block_Template_Request>
    #[serde(rename = "curtime")]
    #[getset(get_copy = "pub")]
    pub(crate) cur_time: DateTime32,

    /// The expected difficulty for the new block displayed in compact form.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    pub(crate) bits: CompactDifficulty,

    /// The height of the next block in the best chain.
    // Optional TODO: use Height type, but check that deserialized heights are within Height::MAX
    #[getset(get_copy = "pub")]
    pub(crate) height: u32,

    /// > the maximum time allowed
    ///
    /// <https://en.bitcoin.it/wiki/BIP_0023#Mutations>
    ///
    /// On testnet, the minimum and maximum times are narrowed to the range that matches the
    /// template's difficulty, so we need to tell miners what the maximum valid time is.
    ///
    /// This field is not in `zcashd` or the Zcash RPC reference yet.
    ///
    /// Currently, some miners just use `min_time` or `cur_time`. Others calculate `max_time` from the
    /// fixed 90 minute consensus rule, or a smaller fixed interval (like 1000s).
    /// Some miners don't check the maximum time. This can cause invalid blocks after network downtime,
    /// a significant drop in the hash rate, or after the testnet minimum difficulty interval.
    #[serde(rename = "maxtime")]
    #[getset(get_copy = "pub")]
    pub(crate) max_time: DateTime32,

    /// Identifies this prepared mining candidate.
    #[serde(rename = "workid")]
    #[getset(get = "pub")]
    pub(crate) work_id: String,

    /// > only relevant for long poll responses:
    /// > indicates if work received prior to this response remains potentially valid (default)
    /// > and should have its shares submitted;
    /// > if false, the miner may wish to discard its share queue
    ///
    /// <https://en.bitcoin.it/wiki/BIP_0022#Optional:_Long_Polling>
    ///
    /// This field is not in `zcashd` or the Zcash RPC reference yet.
    ///
    /// In Zebra, `submit_old` is `false` when the tip block changed or max time is reached,
    /// and `true` if only the mempool transactions have changed.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(default)]
    #[serde(rename = "submitold")]
    #[getset(get_copy = "pub")]
    pub(crate) submit_old: Option<bool>,
}

impl fmt::Debug for BlockTemplateResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // A block with a lot of transactions can be extremely long in logs.
        let mut transactions_truncated = self.transactions.clone();
        if self.transactions.len() > 4 {
            // Remove transaction 3 onwards, but leave the last transaction
            let end = self.transactions.len() - 2;
            transactions_truncated.splice(3..=end, Vec::new());
        }

        f.debug_struct("GetBlockTemplate")
            .field("capabilities", &self.capabilities)
            .field("version", &self.version)
            .field("previous_block_hash", &self.previous_block_hash)
            .field("block_commitments_hash", &self.block_commitments_hash)
            .field("light_client_root_hash", &self.light_client_root_hash)
            .field("final_sapling_root_hash", &self.final_sapling_root_hash)
            .field("default_roots", &self.default_roots)
            .field("transaction_count", &self.transactions.len())
            .field("transactions", &transactions_truncated)
            .field("coinbase_txn", &self.coinbase_txn)
            .field("long_poll_id", &self.long_poll_id)
            .field("target", &self.target)
            .field("min_time", &self.min_time)
            .field("mutable", &self.mutable)
            .field("nonce_range", &self.nonce_range)
            .field("sigop_limit", &self.sigop_limit)
            .field("size_limit", &self.size_limit)
            .field("cur_time", &self.cur_time)
            .field("bits", &self.bits)
            .field("height", &self.height)
            .field("max_time", &self.max_time)
            .field("work_id", &self.work_id)
            .field("submit_old", &self.submit_old)
            .finish()
    }
}

impl BlockTemplateResponse {
    /// Returns a `Vec` of capabilities supported by the `getblocktemplate` RPC
    pub fn all_capabilities() -> Vec<String> {
        CAPABILITIES_FIELD.iter().map(ToString::to_string).collect()
    }

    /// Returns a new [`BlockTemplateResponse`] struct, based on the supplied arguments and defaults.
    ///
    /// The result of this method only depends on the supplied arguments and constants.
    ///
    /// Returns an error if the coinbase transaction cannot be built, for example because
    /// the chain tip's value pools make the ZIP 234 NSM value balance negative. Its `expect`s
    /// check invariants that the caller already guarantees.
    ///
    /// `bpv1_proposer` embeds the BPv1 `OP_RETURN BP version C` commitment output in
    /// post-NU7 v6 coinbases. Pass it only when the selection of
    /// `mempool_txs` reserved that output; see [`GetBlockTemplateHandler::template_bpv1_proposer`].
    ///
    /// A `precomputed_coinbase` is used as it is, so the caller passes one only when it
    /// already carries the commitment output the template needs, and then passes no
    /// `bpv1_proposer`.
    #[allow(clippy::too_many_arguments, clippy::unwrap_in_result)]
    pub(crate) fn new_internal(
        net: &Network,
        precomputed_coinbase: Option<TransactionTemplate<amount::NegativeOrZero>>,
        miner_params: &MinerParams,
        chain_info: &GetBlockTemplateChainInfo,
        long_poll_id: LongPollId,
        mempool_txs: Vec<zip317::SelectedMempoolTx>,
        submit_old: Option<bool>,
        bpv1_proposer: Option<&Arc<dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook>>,
    ) -> Result<Self, TransactionError> {
        // Determine the next block height.
        let height = chain_info
            .tip_height
            .next()
            .expect("chain tip must be below Height::MAX");

        // Convert transactions into TransactionTemplates.
        #[cfg(not(test))]
        let (mempool_tx_templates, mempool_txs): (Vec<_>, Vec<_>) = mempool_txs
            .into_iter()
            .map(|tx| ((&*tx).into(), tx))
            .unzip();

        // Production keeps the selection order, which is deterministic and puts
        // parents before children. Tests re-sort by dependency depth, then hash,
        // so snapshot tests do not change when the selection order does.
        //
        // # Correctness
        //
        // Transactions that spend outputs created in the same block must appear
        // after the transactions that create those outputs.
        #[cfg(test)]
        let (mempool_tx_templates, mempool_txs): (Vec<_>, Vec<_>) = {
            let mut mempool_txs_with_templates: Vec<(
                InBlockTxDependenciesDepth,
                TransactionTemplate<amount::NonNegative>,
                Arc<VerifiedUnminedTx>,
            )> = mempool_txs
                .into_iter()
                .map(|(min_tx_index, tx)| (min_tx_index, (&*tx).into(), tx))
                .collect();

            // `zcashd` sorts in serialized data order, excluding the length byte.
            // It sometimes seems to do this, but other times the order is arbitrary.
            // Sort by hash, this is faster.
            mempool_txs_with_templates.sort_by_key(|(min_tx_index, tx_template, _tx)| {
                (*min_tx_index, tx_template.hash.bytes_in_display_order())
            });

            mempool_txs_with_templates
                .into_iter()
                .map(|(_, template, tx)| (template, tx))
                .unzip()
        };

        let txs_fee = mempool_txs
            .iter()
            .map(|tx| tx.miner_fee)
            .sum::<amount::Result<Amount<NonNegative>>>()
            .expect("mempool tx fees must be non-negative");

        let nsm_value_balance = if is_zip234_active(net, height) {
            Some(parent_nsm_value_balance(
                chain_info.value_pools.nsm_value_balance_amount(),
            )?)
        } else {
            None
        };

        let coinbase_txn = match precomputed_coinbase {
            Some(coinbase_txn) => coinbase_txn,
            None => {
                // Selection already reserved the commitment output, so the block stays within
                // `MAX_BLOCK_BYTES` whatever the proposer returns.
                let bpv1_commitment = bpv1_proposer.and_then(|proposer| {
                    bpv1_template_commitment_from_templates(
                        proposer.as_ref(),
                        chain_info.chain_history_root,
                        height,
                        &mempool_txs,
                        &mempool_tx_templates,
                    )
                });
                // ZIP 234 derives the subsidy from the money reserve after the parent, which
                // is the chain tip this template builds on.
                TransactionTemplate::new_coinbase(
                    net,
                    height,
                    miner_params,
                    txs_fee,
                    nsm_value_balance,
                    bpv1_commitment.as_ref().map(|c| c.as_slice()),
                )?
            }
        };

        let default_roots = DefaultRoots::from_coinbase(
            net,
            height,
            &coinbase_txn,
            chain_info.chain_history_root,
            &mempool_txs,
        );

        // Convert difficulty
        let target = chain_info
            .expected_difficulty
            .to_expanded()
            .expect("state always returns a valid difficulty value");

        // Convert default values
        let capabilities: Vec<String> = Self::all_capabilities();
        let mutable: Vec<String> = MUTABLE_FIELD.iter().map(ToString::to_string).collect();

        tracing::debug!(
            selected_txs = ?mempool_txs
                .iter()
                .map(|tx| (tx.transaction.id().mined_id(), tx.unpaid_actions))
                .collect::<Vec<_>>(),
            "creating template ... "
        );

        Ok(BlockTemplateResponse {
            capabilities,

            version: ZCASH_BLOCK_VERSION,

            previous_block_hash: chain_info.tip_hash,
            block_commitments_hash: default_roots.block_commitments_hash,
            light_client_root_hash: default_roots.block_commitments_hash,
            final_sapling_root_hash: default_roots.block_commitments_hash,
            default_roots,

            transactions: mempool_tx_templates,
            work_tx_count: None,
            work_tx_bytes: None,

            coinbase_txn,

            long_poll_id,

            target,

            min_time: chain_info.min_time,

            mutable,

            nonce_range: NONCE_RANGE_FIELD.to_string(),

            sigop_limit: MAX_BLOCK_SIGOPS,

            size_limit: miner_params.max_template_bytes(),

            cur_time: chain_info.cur_time,

            bits: chain_info.expected_difficulty,

            height: height.0,

            max_time: chain_info.max_time,

            work_id: new_work_id(),

            submit_old,
        })
    }
}

/// A coinbase for an empty block, built while the long poll waits for the block's parent.
#[derive(Clone, Debug)]
pub(crate) struct PrecomputedCoinbase {
    /// The coinbase transaction.
    pub(crate) coinbase: TransactionTemplate<amount::NegativeOrZero>,
    /// The BPv1 commitment payload the coinbase carries, if any.
    pub(crate) bpv1_commitment:
        Option<[u8; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN]>,
}

/// Prepares the BPv1 commitment payload using already-serialized [`TransactionTemplate`] bytes
/// so large templates avoid re-serializing every transaction a second time.
pub(crate) fn bpv1_template_commitment_from_templates(
    proposer: &dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook,
    light_client_root: Option<block::ChainHistoryMmrRootHash>,
    height: block::Height,
    body: &[Arc<VerifiedUnminedTx>],
    templates: &[TransactionTemplate<amount::NonNegative>],
) -> Option<[u8; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN]> {
    debug_assert_eq!(body.len(), templates.len());
    let light_client_root: [u8; 32] = light_client_root?.into();
    let total_bytes: usize = templates.iter().map(|t| t.data.as_ref().len()).sum();
    let mut after_coinbase = Vec::with_capacity(body.len());
    let mut body_after_coinbase = Vec::with_capacity(total_bytes);
    let mut lengths = Vec::with_capacity(body.len());
    for (tx, template) in body.iter().zip(templates) {
        lengths.push(u32::try_from(template.data.as_ref().len()).ok()?);
        after_coinbase.push(tx.transaction.id());
        body_after_coinbase.extend_from_slice(template.data.as_ref());
    }
    proposer.prepare_template_with_lengths(
        light_client_root,
        height,
        &after_coinbase,
        &lengths,
        &body_after_coinbase,
    )
}

/// Prepares the BPv1 commitment payload for a template at `height` whose transactions after
/// the coinbase are `body`, on a parent whose light-client root is `light_client_root`.
///
/// Returns `None` when the parent has no light-client root, a transaction does not
/// serialize, or `proposer` declines.
pub(crate) fn bpv1_template_commitment(
    proposer: &dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook,
    light_client_root: Option<block::ChainHistoryMmrRootHash>,
    height: block::Height,
    body: &[Arc<VerifiedUnminedTx>],
) -> Option<[u8; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN]> {
    use zakura_chain::serialization::ZcashSerialize;

    let light_client_root: [u8; 32] = light_client_root?.into();
    let mut after_coinbase = Vec::with_capacity(body.len());
    let mut body_after_coinbase = Vec::new();
    let mut lengths = Vec::with_capacity(body.len());
    for tx in body {
        let start = body_after_coinbase.len();
        after_coinbase.push(tx.transaction.id());
        tx.transaction
            .transaction()
            .zcash_serialize(&mut body_after_coinbase)
            .ok()?;
        lengths.push(u32::try_from(body_after_coinbase.len() - start).ok()?);
    }
    proposer.prepare_template_with_lengths(
        light_client_root,
        height,
        &after_coinbase,
        &lengths,
        &body_after_coinbase,
    )
}

fn new_work_id() -> String {
    let mut bytes = [0; 16];
    rand_10::rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
/// A `getblocktemplate` RPC response.
pub enum GetBlockTemplateResponse {
    /// `getblocktemplate` RPC request in template mode.
    TemplateMode(Box<BlockTemplateResponse>),

    /// `getblocktemplate` RPC request in proposal mode.
    ProposalMode(BlockProposalResponse),
}

impl GetBlockTemplateResponse {
    /// Strip only the outgoing copy after the server has retained the complete candidate.
    pub(crate) fn for_miner(mut self, compact: bool) -> Self {
        if compact && MAX_BLOCK_BYTES == 256_000_000 {
            if let Self::TemplateMode(template) = &mut self {
                if !template.work_id.is_empty() {
                    template.work_tx_count = Some(template.transactions.len());
                    template.work_tx_bytes = Some(
                        template
                            .transactions
                            .iter()
                            .map(|tx| tx.data.as_ref().len())
                            .sum(),
                    );
                    template.transactions.clear();
                }
            }
        }
        self
    }

    /// Returns the inner template, if the response is in template mode.
    pub fn try_into_template(self) -> Option<BlockTemplateResponse> {
        match self {
            Self::TemplateMode(template) => Some(*template),
            Self::ProposalMode(_) => None,
        }
    }

    /// Whether this is a template with transactions besides the coinbase, so that it can be many
    /// megabytes long.
    pub(crate) fn has_transactions(&self) -> bool {
        matches!(self, Self::TemplateMode(template) if !template.transactions.is_empty())
    }
}

/// Miner parameters.
#[derive(Clone, Debug)]
pub struct MinerParams {
    /// Address for receiving miner subsidy and tx fees.
    addr: MinerAddress,

    /// Optional data to include in the coinbase input script.
    data: Option<PushValue>,

    /// Optional shielded memo for the miner's coinbase transaction.
    ///
    /// Applies only if [`Self::addr`] contains a shielded component.
    memo: Option<MemoBytes>,

    /// The gateway the coinbase names, when the miner announces one.
    mesh_commitment: Option<MinerMeshCommitment>,

    /// Whether coinbases may pay the miner through Ironwood. See
    /// [`Self::disable_ironwood_rewards`].
    ironwood_rewards: bool,

    /// The shielded pool freezes. No block template has a component in a frozen pool.
    shielded_pool_freezes: ShieldedPoolFreezes,
    /// The most serialized bytes a template fills, at most [`MAX_BLOCK_BYTES`].
    max_template_bytes: u64,
}

/// The most serialized bytes a template fills, given `configured`
/// `mining.max_template_bytes`. Only a `ZAKURA_LARGE_BLOCK_EXPERIMENT` build
/// (`experiment`) honors it, and never above [`MAX_BLOCK_BYTES`].
pub(crate) fn template_bytes_limit(configured: Option<u64>, experiment: bool) -> u64 {
    match configured {
        Some(bytes) if experiment => bytes.min(MAX_BLOCK_BYTES),
        _ => MAX_BLOCK_BYTES,
    }
}

/// Builds the coinbase input data for a block Zakura constructs.
///
/// Returns the [`ZAKURA_COINBASE_MARKER`], followed by the
/// [`ZAKURA_COINBASE_SEPARATOR`] and `extra` when `extra` is non-empty.
fn coinbase_data(extra: &[u8]) -> Vec<u8> {
    let mut bytes = ZAKURA_COINBASE_MARKER.as_bytes().to_vec();
    if !extra.is_empty() {
        bytes.extend_from_slice(ZAKURA_COINBASE_SEPARATOR.as_bytes());
        bytes.extend_from_slice(extra);
    }
    bytes
}

impl MinerParams {
    /// Creates a new instance of [`MinerParams`].
    // The `push_value` below `expect`s a type-guaranteed invariant
    // (`extra_coinbase_data` is length-validated), not a recoverable error.
    #[allow(clippy::unwrap_in_result)]
    pub fn new(net: &Network, conf: config::mining::Config) -> Result<Self, MinerParamsError> {
        let addr = conf
            .miner_address
            .map(|addr| MinerAddress::try_from_zcash_address(net, addr))
            .ok_or(MinerParamsError::MissingAddr)??;

        // Always tag the coinbase with the Zakura marker, even without configured
        // `extra_coinbase_data`, so every block Zakura builds is identifiable. The type
        // of `extra_coinbase_data` bounds its length, so the marker, separator, and
        // data always fit in a single push.
        let user_data = conf.extra_coinbase_data.as_deref().unwrap_or_default();
        let data = Some(
            push_value(&coinbase_data(user_data.as_bytes()))
                .expect("coinbase data fits in a push: extra_coinbase_data is length-validated"),
        );

        let memo = conf
            .miner_memo
            .map(|memo| MemoBytes::from_bytes(memo.as_bytes()))
            .transpose()?;

        Ok(Self {
            addr,
            data,
            memo,
            // The gateway is set at startup: this node's ID or the relay
            // `mining.miner_mesh_gateways` names.
            mesh_commitment: None,
            ironwood_rewards: true,
            shielded_pool_freezes: ShieldedPoolFreezes::builtin(net),
            max_template_bytes: template_bytes_limit(
                conf.max_template_bytes,
                option_env!("ZAKURA_LARGE_BLOCK_EXPERIMENT").is_some(),
            ),
        })
    }

    /// Returns the miner address.
    pub fn addr(&self) -> &MinerAddress {
        &self.addr
    }

    /// Returns the miner data.
    pub fn data(&self) -> &Option<PushValue> {
        &self.data
    }

    /// Returns the miner memo.
    pub fn memo(&self) -> Option<&MemoBytes> {
        self.memo.as_ref()
    }

    /// Returns the most serialized bytes a template fills.
    pub fn max_template_bytes(&self) -> u64 {
        self.max_template_bytes
    }

    /// Returns the gateway every coinbase names, if the miner announces one.
    pub fn mesh_commitment(&self) -> Option<MinerMeshCommitment> {
        self.mesh_commitment
    }

    /// Makes every coinbase name the gateway in `commitment`.
    pub fn set_mesh_commitment(&mut self, commitment: MinerMeshCommitment) {
        self.mesh_commitment = Some(commitment);
    }

    /// Returns whether coinbases may pay the miner through Ironwood.
    pub(crate) fn ironwood_rewards(&self) -> bool {
        self.ironwood_rewards
    }

    /// Makes every coinbase pay the miner address's transparent receiver, even after NU6.3,
    /// when it would otherwise pay the address's Ironwood receiver. A coinbase for an address
    /// without a transparent receiver then fails to build.
    pub fn disable_ironwood_rewards(&mut self) {
        self.ironwood_rewards = false;
    }

    /// Returns the shielded pool freezes that the block templates follow.
    pub(crate) fn shielded_pool_freezes(&self) -> &ShieldedPoolFreezes {
        &self.shielded_pool_freezes
    }

    /// Sets the shielded pool freezes, which default to the built-in freeze heights of the
    /// network. From a freeze height, coinbases don't pay into the frozen pool, and templates
    /// leave out mempool transactions with a component in it.
    pub fn set_shielded_pool_freezes(&mut self, shielded_pool_freezes: ShieldedPoolFreezes) {
        self.shielded_pool_freezes = shielded_pool_freezes;
    }

    /// Randomizes the memo.
    pub fn randomize_memo(&mut self) {
        let mut random = [0u8; 512];
        rand_10::rng().fill_bytes(&mut random);
        self.memo = Some(MemoBytes::from_bytes(&random).unwrap());
    }

    /// Randomizes the miner data, keeping the `🌸` marker prefix and separator.
    pub fn randomize_data(&mut self) {
        let mut random = [0u8; 32];
        rand_10::rng().fill_bytes(&mut random);
        self.data = push_value(&coinbase_data(&random));
    }
}

impl From<MinerAddress> for MinerParams {
    fn from(addr: MinerAddress) -> Self {
        Self {
            addr,
            data: None,
            memo: None,
            mesh_commitment: None,
            ironwood_rewards: true,
            shielded_pool_freezes: ShieldedPoolFreezes::default(),
            max_template_bytes: MAX_BLOCK_BYTES,
        }
    }
}

/// Errors that can occur when creating [`MinerParams`].
#[derive(Debug, thiserror::Error)]
pub enum MinerParamsError {
    #[error("Missing miner address")]
    MissingAddr,
    #[error("Invalid miner address: {0}")]
    InvalidAddr(zcash_address::ConversionError<&'static str>),
    #[error(transparent)]
    InvalidMemo(#[from] zcash_protocol::memo::Error),
}

impl From<zcash_address::ConversionError<&'static str>> for MinerParamsError {
    fn from(err: zcash_address::ConversionError<&'static str>) -> Self {
        Self::InvalidAddr(err)
    }
}

/// Handler for the `getblocktemplate` RPC.
#[derive(Clone)]
pub struct GetBlockTemplateHandler<BlockVerifierRouter, SyncStatus>
where
    BlockVerifierRouter: BlockVerifierService,
    SyncStatus: ChainSyncStatus + Clone + Send + Sync + 'static,
{
    /// Miner parameters, including the miner address, data, and memo.
    miner_params: Option<MinerParams>,

    /// The chain verifier, used for submitting blocks.
    block_verifier_router: BlockVerifierRouter,

    /// Reconstructs compact submissions from bounded RPC work-ID aliases.
    prepared_candidates: PreparedCandidateResolver,

    /// The chain sync status, used for checking if Zebra is likely close to the network chain tip.
    #[allow(dead_code)]
    sync_status: SyncStatus,

    /// A channel to send successful block submissions to the block gossip task,
    /// so they can be advertised to peers.
    mined_block_sender: mpsc::UnboundedSender<EarlyMinedBlock>,

    /// Blocks whose hashes were advertised before contextual commit completed.
    pending_blocks: PendingBlockRegistry,

    /// Detached submissions that still own verification or contextual commit work.
    mined_submissions: super::submit_block::MinedSubmissions,

    /// Whether state admission can trigger an early inventory.
    optimistic_block_inventory: bool,

    /// Coalesces detached template preparation work to the newest template.
    template_preparation_queue: TemplatePreparationQueue<QueuedTemplate>,

    /// Shared by foreground construction and long-poll coinbase precomputation.
    template_build_slots: Arc<Semaphore>,

    /// Retains failures so late subscribers cannot miss template withdrawal.
    pub(crate) template_rejections: watch::Sender<TemplateRejections>,

    /// Stops speculative preparation for a parent whose template missed its deadline.
    pub(crate) speculation_breaker: SpeculationBreaker,

    /// Records the stages of each template this handler returns.
    pub(crate) trace: trace::MiningTemplateTrace,

    /// Optional BPv1 proposer hook for template-time commitment and
    /// solved-block publication.
    bpv1_proposer: Option<Arc<dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook>>,
}

impl<BlockVerifierRouter, SyncStatus> GetBlockTemplateHandler<BlockVerifierRouter, SyncStatus>
where
    BlockVerifierRouter: BlockVerifierService,
    SyncStatus: ChainSyncStatus + Clone + Send + Sync + 'static,
{
    /// Creates a handler with its own pending-block registry.
    ///
    /// Use [`Self::set_pending_blocks`] to share one registry with peer serving.
    pub fn new(
        net: &Network,
        conf: config::mining::Config,
        block_verifier_router: BlockVerifierRouter,
        sync_status: SyncStatus,
        mined_block_sender: Option<mpsc::UnboundedSender<EarlyMinedBlock>>,
    ) -> Self {
        let optimistic_block_inventory = conf.optimistic_block_inventory;
        let miner_params = MinerParams::new(net, conf)
            .inspect_err(|error| {
                if !matches!(error, MinerParamsError::MissingAddr) {
                    tracing::warn!(
                        %error,
                        "refused the configured mining.miner_address: getblocktemplate is unavailable"
                    );
                }
            })
            .ok();
        Self {
            miner_params,
            block_verifier_router,
            prepared_candidates: PreparedCandidateResolver::default(),
            sync_status,
            mined_block_sender: mined_block_sender
                .unwrap_or(EarlyMinedBlockChannel::default().sender()),
            pending_blocks: PendingBlockRegistry::default(),
            mined_submissions: Default::default(),
            optimistic_block_inventory,
            template_preparation_queue: TemplatePreparationQueue::default(),
            template_build_slots: Arc::new(Semaphore::new(MAX_TEMPLATE_BUILDS)),
            template_rejections: watch::channel(TemplateRejections::default()).0,
            speculation_breaker: SpeculationBreaker::default(),
            trace: trace::MiningTemplateTrace::default(),
            bpv1_proposer: None,
        }
    }

    /// Shares one pending-block registry with peer serving.
    pub(crate) fn set_pending_blocks(&mut self, pending_blocks: PendingBlockRegistry) {
        self.pending_blocks = pending_blocks;
    }

    /// Attaches the optional BPv1 proposer hook.
    pub(crate) fn set_bpv1_proposer(
        &mut self,
        proposer: Arc<dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook>,
    ) {
        self.bpv1_proposer = Some(proposer);
    }

    /// Returns the BPv1 proposer if a template at `height` carries a commitment.
    ///
    /// Each template asks once. Selection reserves the commitment output from the answer, and
    /// the build embeds the commitment only if it receives the proposer.
    pub(crate) fn template_bpv1_proposer(
        &self,
        height: block::Height,
    ) -> Option<Arc<dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook>> {
        self.bpv1_proposer
            .as_ref()
            .filter(|proposer| proposer.should_prepare_template(height))
            .cloned()
    }

    /// Returns a cloned handle to the optional BPv1 proposer hook, if attached.
    pub(crate) fn bpv1_proposer(
        &self,
    ) -> Option<Arc<dyn zakura_node_services::bpv1_proposer::Bpv1ProposerHook>> {
        self.bpv1_proposer.clone()
    }

    /// Runs one template build at a time across RPC clones, where its `work` belongs.
    ///
    /// A proof build runs off the async worker and keeps its capacity until it finishes, even
    /// if the caller stops waiting for it.
    pub(crate) async fn run_template_build<T: Send + 'static>(
        &self,
        work: TemplateBuildWork,
        build: impl FnOnce() -> T + Send + 'static,
    ) -> RpcResult<T> {
        let permit = tokio::time::timeout(
            TEMPLATE_BUILD_WAIT,
            self.template_build_slots.clone().acquire_owned(),
        )
        .await
        .map_err(|_| {
            ErrorObject::new(
                LegacyCode::Misc,
                "timed out waiting for mining template construction capacity",
            )
        })?
        .map_misc_error()?;

        match work {
            TemplateBuildWork::ProofFree => {
                let _permit = permit;
                // A panic becomes an RPC error, as it does when the build runs on a blocking
                // thread.
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(build))
                    .map_err(|panic| {
                        let message = panic
                            .downcast_ref::<&str>()
                            .map(ToString::to_string)
                            .or_else(|| panic.downcast_ref::<String>().cloned())
                            .unwrap_or_default();
                        format!("mining template construction panicked: {message}")
                    })
                    .map_misc_error()
            }
            TemplateBuildWork::Proof => tokio::task::spawn_blocking(move || {
                // Dropping the RPC future cannot release capacity while this job still owns work.
                let _permit = permit;
                build()
            })
            .await
            .map_misc_error(),
        }
    }

    pub(crate) fn reserve_mined_submission(
        &self,
        hash: block::Hash,
    ) -> Result<super::submit_block::MinedSubmission, super::submit_block::SubmitBlockErrorResponse>
    {
        self.mined_submissions.reserve(hash)
    }

    /// Returns the miner parameters, including the address, data, and memo.
    pub fn miner_params(&self) -> Option<&MinerParams> {
        self.miner_params.as_ref()
    }

    /// Returns the sync status.
    #[allow(dead_code)]
    pub fn sync_status(&self) -> SyncStatus {
        self.sync_status.clone()
    }

    /// Returns the block verifier router.
    pub fn block_verifier_router(&self) -> BlockVerifierRouter {
        self.block_verifier_router.clone()
    }

    /// Returns the prepared-candidate resolver.
    pub(crate) fn prepared_candidates(&self) -> PreparedCandidateResolver {
        self.prepared_candidates.clone()
    }

    /// Returns a sender for the owned mined-block lifecycle task.
    pub fn mined_block_sender(&self) -> mpsc::UnboundedSender<EarlyMinedBlock> {
        self.mined_block_sender.clone()
    }

    /// Returns the shared pending-block registry.
    pub fn pending_blocks(&self) -> PendingBlockRegistry {
        self.pending_blocks.clone()
    }

    /// Returns whether early mined-block inventory is enabled.
    pub fn optimistic_block_inventory(&self) -> bool {
        self.optimistic_block_inventory
    }

    /// Queues a server template, and returns it with the worker slot for a new loop.
    pub(crate) fn queue_template_preparation(
        &self,
        template: QueuedTemplate,
    ) -> Option<(QueuedTemplate, PreparationWorker<QueuedTemplate>)> {
        self.template_preparation_queue.enqueue(template)
    }

    /// Makes every coinbase this handler builds name the gateway in `commitment`.
    ///
    /// Does nothing without miner parameters, because the handler then builds no coinbase.
    pub(crate) fn set_mesh_commitment(&mut self, commitment: MinerMeshCommitment) {
        if let Some(miner_params) = &mut self.miner_params {
            miner_params.set_mesh_commitment(commitment);
        }
    }

    /// Makes every coinbase this handler builds pay the miner's transparent receiver. See
    /// [`MinerParams::disable_ironwood_rewards`].
    pub(crate) fn disable_ironwood_rewards(&mut self) {
        if let Some(miner_params) = &mut self.miner_params {
            miner_params.disable_ironwood_rewards();
        }
    }

    /// Sets the shielded pool freezes that the coinbases and templates this handler builds follow.
    /// See [`MinerParams::set_shielded_pool_freezes`].
    ///
    /// Does nothing without miner parameters, because the handler then builds no template.
    pub(crate) fn set_shielded_pool_freezes(&mut self, shielded_pool_freezes: ShieldedPoolFreezes) {
        if let Some(miner_params) = &mut self.miner_params {
            miner_params.set_shielded_pool_freezes(shielded_pool_freezes);
        }
    }

    /// Randomizes the coinbase data, if miner parameters are set.
    pub fn randomize_coinbase_data(&mut self) {
        if let Some(miner_params) = &mut self.miner_params {
            miner_params.randomize_data();
            miner_params.randomize_memo();
        }
    }
}

impl<BlockVerifierRouter, SyncStatus> fmt::Debug
    for GetBlockTemplateHandler<BlockVerifierRouter, SyncStatus>
where
    BlockVerifierRouter: BlockVerifierService,
    SyncStatus: ChainSyncStatus + Clone + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Skip fields without debug impls
        f.debug_struct("GetBlockTemplateHandler")
            .field("miner_params", &self.miner_params)
            .finish()
    }
}

// - Parameter checks

/// Checks that `data` is omitted in `Template` mode or provided in `Proposal` mode,
///
/// Returns an error if there's a mismatch between the mode and whether `data` is provided.
pub fn check_parameters(parameters: &Option<GetBlockTemplateParameters>) -> RpcResult<()> {
    let Some(parameters) = parameters else {
        return Ok(());
    };

    match parameters {
        GetBlockTemplateParameters {
            mode: GetBlockTemplateRequestMode::Template,
            data: None,
            ..
        }
        | GetBlockTemplateParameters {
            mode: GetBlockTemplateRequestMode::Proposal,
            data: Some(_),
            ..
        } => Ok(()),

        GetBlockTemplateParameters {
            mode: GetBlockTemplateRequestMode::Proposal,
            data: None,
            ..
        } => Err(ErrorObject::new(
            ErrorCode::InvalidParams,
            "\"data\" parameter must be \
                provided in \"proposal\" mode",
        )),

        GetBlockTemplateParameters {
            mode: GetBlockTemplateRequestMode::Template,
            data: Some(_),
            ..
        } => Err(ErrorObject::new(
            ErrorCode::InvalidParams,
            "\"data\" parameter must be \
                omitted in \"template\" mode",
        )),
    }
}

/// Validates a proposal, registering its work ID only after successful verification.
pub(crate) async fn validate_block_proposal<BlockVerifierRouter, Tip>(
    mut block_verifier_router: BlockVerifierRouter,
    block_proposal_bytes: Vec<u8>,
    net: &Network,
    latest_chain_tip: Tip,
    prepared_candidates: PreparedCandidateResolver,
    work_id: Option<&str>,
) -> RpcResult<GetBlockTemplateResponse>
where
    BlockVerifierRouter: Service<
            zakura_consensus::Request,
            Response = block::Hash,
            Error = zakura_consensus::BoxError,
        > + Clone
        + Send
        + Sync
        + 'static,
    Tip: ChainTip + Clone + Send + Sync + 'static,
{
    check_synced_to_tip(net, latest_chain_tip)?;

    let block = match Block::zcash_deserialize_bounded(&mut block_proposal_bytes.as_slice()) {
        Ok(block) => block,
        Err(parse_error) => {
            tracing::info!(
                ?parse_error,
                "error response from block parser in CheckProposal request"
            );

            return Ok(BlockProposalResponse::rejected(
                "invalid proposal format",
                parse_error.into(),
            )
            .into());
        }
    };

    let block = Arc::new(block);
    let block_verifier_router_response = block_verifier_router
        .ready()
        .await
        .map_err(|error| ErrorObject::new(0, error.to_string()))?
        .call(zakura_consensus::Request::Prepare {
            block: block.clone().into(),
            source: zakura_consensus::PreparedCandidateSource::ClientProposal,
        })
        .await;

    if block_verifier_router_response.is_ok() {
        // Keep the proposal so that submitting it solved, by work ID or in full, reuses it.
        match work_id {
            Some(work_id) => prepared_candidates.insert(
                block,
                work_id,
                zakura_consensus::PreparedCandidateSource::ClientProposal,
                net,
            ),
            None => prepared_candidates.retain(
                block,
                zakura_consensus::PreparedCandidateSource::ClientProposal,
            ),
        }
    }

    Ok(block_verifier_router_response
        .map(|_hash| BlockProposalResponse::Valid)
        .unwrap_or_else(|verify_chain_error| {
            tracing::info!(
                ?verify_chain_error,
                "error response from block_verifier_router in CheckProposal request"
            );

            BlockProposalResponse::rejected("invalid proposal", verify_chain_error)
        })
        .into())
}

// - State and syncer checks

/// Why the local best tip is too old to mine on.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum NotSyncedToTip {
    /// The state has no best tip yet.
    NoTip,
    /// The best tip's block time is more than [`MAX_TIME_SINCE_CHAIN_TIP`]
    /// older than the local clock.
    TipTooOld {
        /// The height of the local best tip.
        local_tip_height: block::Height,
        /// How much older the tip's block time is than the local clock.
        time_since_tip: chrono::Duration,
    },
}

/// Returns `Ok` if the local best tip's block time is at most
/// [`MAX_TIME_SINCE_CHAIN_TIP`] older than the local clock, so the node is
/// synced enough to mine.
///
/// Always `Ok` on test networks. The answer may be wrong if the local clock
/// is skewed, and it changes as the clock moves even when the tip does not.
pub fn synced_to_tip(
    network: &Network,
    latest_chain_tip: &impl ChainTip,
) -> Result<(), NotSyncedToTip> {
    if network.is_a_test_network() {
        return Ok(());
    }

    let (local_tip_height, local_tip_time) = latest_chain_tip
        .best_tip_height_and_block_time()
        .ok_or(NotSyncedToTip::NoTip)?;
    let time_since_tip = chrono::Utc::now() - local_tip_time;

    if time_since_tip > MAX_TIME_SINCE_CHAIN_TIP {
        return Err(NotSyncedToTip::TipTooOld {
            local_tip_height,
            time_since_tip,
        });
    }

    Ok(())
}

/// Returns an error if the local best tip's block time is more than
/// [`MAX_TIME_SINCE_CHAIN_TIP`] older than the local clock.
///
/// [`synced_to_tip`] decides; this turns its answer into the RPC error and
/// logs a tip that is too old. It returns early with `Ok(())` on test
/// networks, and the error might be incorrect if the local clock is skewed.
pub fn check_synced_to_tip<Tip>(network: &Network, latest_chain_tip: Tip) -> RpcResult<()>
where
    Tip: ChainTip + Clone + Send + Sync + 'static,
{
    match synced_to_tip(network, &latest_chain_tip) {
        Ok(()) => Ok(()),
        Err(NotSyncedToTip::NoTip) => Err(ErrorObject::new(
            LegacyCode::Misc,
            "no chain tip available yet",
        )),
        Err(NotSyncedToTip::TipTooOld {
            local_tip_height,
            time_since_tip,
        }) => {
            tracing::info!(
                ?time_since_tip,
                ?local_tip_height,
                "Zakura has not synced to the chain tip. \
                 Hint: check your network connection, clock, and time zone settings."
            );

            Err(ErrorObject::new(
                NOT_SYNCED_ERROR_CODE,
                format!(
                    "Zakura has not synced to the chain tip, \
                     time since local tip: {time_since_tip}, \
                     local tip: {local_tip_height:?}. \
                     Hint: check your network connection, clock, and time zone settings."
                ),
            ))
        }
    }
}

// - State and mempool data fetches

/// Returns the state data for the block template.
///
/// You should call `check_synced_to_tip()` before calling this function.
/// If the state does not have enough blocks, returns an error.
pub async fn fetch_chain_info<State>(state: State) -> RpcResult<GetBlockTemplateChainInfo>
where
    State: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + Sync
        + 'static,
{
    let request = zakura_state::ReadRequest::ChainInfo;
    let response = state
        .oneshot(request.clone())
        .await
        .map_err(|error| ErrorObject::new(0, error.to_string()))?;

    let chain_info = match response {
        zakura_state::ReadResponse::ChainInfo(chain_info) => chain_info,
        _ => unreachable!("incorrect response to {request:?}"),
    };

    Ok(chain_info)
}

/// Returns the transactions that are currently in `mempool`, or None if the
/// `last_seen_tip_hash` from the mempool response doesn't match the tip hash from the state.
///
/// You should call `check_synced_to_tip()` before calling this function.
/// If the mempool is inactive because Zebra is not synced to the tip, returns no transactions.
pub async fn fetch_mempool_transactions<Mempool>(
    mempool: Mempool,
    chain_tip_hash: block::Hash,
) -> RpcResult<Option<(Vec<Arc<VerifiedUnminedTx>>, TransactionDependencies)>>
where
    Mempool: Service<
            mempool::Request,
            Response = mempool::Response,
            Error = zakura_node_services::BoxError,
        > + 'static,
    Mempool::Future: Send,
{
    let response = mempool
        .oneshot(mempool::Request::FullTransactions)
        .await
        .map_err(|error| ErrorObject::new(0, error.to_string()))?;

    let mempool::Response::FullTransactions {
        transactions,
        transaction_dependencies,
        last_seen_tip_hash,
    } = response
    else {
        unreachable!("unmatched response to a mempool::FullTransactions request")
    };

    // Check that the mempool and state were in sync when we made the requests
    Ok((last_seen_tip_hash == chain_tip_hash).then_some((transactions, transaction_dependencies)))
}

//! Transaction-related types.

use std::sync::Arc;

use crate::methods::arrayhex;
use chrono::{DateTime, Utc};
use derive_new::new;
use getset::{CopyGetters, Getters};
use hex::ToHex;
use zcash_script::script::Asm;

use zakura_chain::{
    amount::{self, Amount, NegativeAllowed, NegativeOrZero, NonNegative},
    block::{self, merkle::AUTH_DIGEST_PLACEHOLDER, Height},
    miner_mesh::MinerMeshCommitment,
    orchard,
    parameters::{
        subsidy::{
            block_subsidy, funding_stream_values, miner_fee_share, miner_subsidy,
            V7CoinbaseIssuance,
        },
        Network, NetworkUpgrade,
    },
    sapling::ValueCommitment,
    serialization::{CompactSizeMessage, ZcashSerialize},
    shielded_pool::ShieldedPool,
    transaction::{
        self, v7::MAX_COINBASE_DATA_LEN, SerializedTransaction, ShieldedActionCounts, Transaction,
        VerifiedUnminedTx,
    },
    transparent::{PqLock, Script},
};
use zakura_consensus::{error::TransactionError, funding_stream_address};
use zakura_script::Sigops;
use zakura_state::IntoDisk;
use zcash_primitives::transaction::{
    builder::{cached_orchard_proving_key, BuildConfig, Builder, V7CoinbaseConfig},
    components::orchard::{bundle_version_for_branch, ACTION_SIZE},
    v7::MinerPoll as V7MinerPoll,
    TxVersion,
};
use zcash_protocol::{
    consensus::{BlockHeight, BranchId},
    memo::MemoBytes,
    value::Zatoshis,
};
use zcash_transparent::{
    address::TransparentAddress, bundle::TxOut, coinbase::MAX_COINBASE_SCRIPT_LEN,
};

mod no_sapling;

use super::zec::Zec;
use super::{
    super::opthex,
    get_block_template::{MinerAddress, MinerParams},
};
use no_sapling::NoSaplingProver;

/// Cached parsed [`Transaction`] retained on locally constructed [`TransactionTemplate`]s so
/// `proposal_block_from_template` avoids re-deserializing megabytes of already-parsed mempool
/// transactions. Excluded from serde and equality so locally constructed and deserialized
/// templates compare equal.
#[derive(Clone, Debug, Default)]
pub(crate) struct CachedParsedTx(Option<Arc<Transaction>>);

impl PartialEq for CachedParsedTx {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for CachedParsedTx {}

/// Transaction data and fields needed to generate blocks using the `getblocktemplate` RPC.
#[derive(
    Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
#[serde(bound = "FeeConstraint: amount::Constraint + Clone")]
pub struct TransactionTemplate<FeeConstraint>
where
    FeeConstraint: amount::Constraint + Clone + Copy,
{
    /// The hex-encoded serialized data for this transaction.
    #[serde(with = "crate::methods::hex_data")]
    #[getset(get = "pub")]
    pub(crate) data: SerializedTransaction,

    /// The transaction ID of this transaction.
    #[serde(with = "crate::methods::hex_data::display_hash")]
    #[getset(get_copy = "pub")]
    pub(crate) hash: transaction::Hash,

    /// The authorizing data digest of a v5 transaction, or a placeholder for older versions.
    #[serde(rename = "authdigest")]
    #[serde(with = "crate::methods::hex_data::display_hash")]
    #[getset(get_copy = "pub")]
    pub(crate) auth_digest: transaction::AuthDigest,

    /// The transactions in this block template that this transaction depends upon.
    /// These are 1-based indexes in the `transactions` list.
    ///
    /// Zebra's mempool does not support transaction dependencies, so this list is always empty.
    ///
    /// We use `u16` because 2 MB blocks are limited to around 39,000 transactions.
    #[getset(get = "pub")]
    pub(crate) depends: Vec<u16>,

    /// The fee for this transaction.
    ///
    /// Non-coinbase transactions must be `NonNegative`.
    /// A coinbase reports the negative fees it collects, excluding the block subsidy
    /// and the NU7 NSM contribution. Its fee must be `NegativeOrZero`.
    /// Non-coinbase entries report the full fee before the aggregate NSM split.
    #[getset(get_copy = "pub")]
    pub(crate) fee: Amount<FeeConstraint>,

    /// The number of transparent signature operations in this transaction.
    #[getset(get_copy = "pub")]
    pub(crate) sigops: u32,

    /// Is this transaction required in the block?
    ///
    /// Coinbase transactions are required, all other transactions are not.
    #[getset(get_copy = "pub")]
    pub(crate) required: bool,

    /// Cached parsed transaction, populated for locally built mempool templates.
    #[serde(skip)]
    #[new(default)]
    pub(crate) parsed: CachedParsedTx,
}

impl<FeeConstraint> TransactionTemplate<FeeConstraint>
where
    FeeConstraint: amount::Constraint + Clone + Copy,
{
    /// Returns the cached parsed transaction if this template was constructed locally from an
    /// already-parsed transaction.
    pub(crate) fn cached_transaction(&self) -> Option<Arc<Transaction>> {
        self.parsed.0.clone()
    }
}

// Convert from a mempool transaction to a non-coinbase transaction template.
impl From<&VerifiedUnminedTx> for TransactionTemplate<NonNegative> {
    fn from(tx: &VerifiedUnminedTx) -> Self {
        assert!(
            !tx.transaction.transaction().is_coinbase(),
            "unexpected coinbase transaction in mempool"
        );

        let mut data = Vec::with_capacity(tx.transaction.size());
        tx.transaction
            .transaction()
            .zcash_serialize(&mut data)
            .expect("writing to a `Vec` cannot fail");

        Self {
            data: data.into(),
            hash: tx.transaction.id().mined_id(),
            auth_digest: tx
                .transaction
                .id()
                .auth_digest()
                .unwrap_or(AUTH_DIGEST_PLACEHOLDER),

            // Always empty, not supported by Zebra's mempool.
            depends: Vec::new(),

            fee: tx.miner_fee,

            // Report the full block-level sigop count (legacy + P2SH) so the template `sigops`
            // field matches what the block verifier charges against `MAX_BLOCK_SIGOPS`.
            sigops: tx.block_sigop_count(),

            // Zebra does not require any transactions except the coinbase transaction.
            required: false,

            parsed: CachedParsedTx(Some(tx.transaction.transaction().clone())),
        }
    }
}

impl From<VerifiedUnminedTx> for TransactionTemplate<NonNegative> {
    fn from(tx: VerifiedUnminedTx) -> Self {
        Self::from(&tx)
    }
}

/// Resources reserved for the coinbase transaction during transaction selection.
#[derive(Clone, Copy)]
pub(super) struct CoinbaseResourceUsage {
    pub(super) max_serialized_size: usize,
    pub(super) sigops: u32,
    pub(super) shielded_action_counts: ShieldedActionCounts,
}

/// Where the miner's share of a coinbase is paid.
#[derive(Clone, Copy)]
enum MinerRewardAddress {
    /// A shielded output, which the coinbase needs a proof for.
    Ironwood(::orchard::Address),
    Transparent(TransparentAddress),
    /// A post-quantum (PQ) transparent output, which only a v7 coinbase can carry.
    PqTransparent(PqLock),
}

impl MinerRewardAddress {
    /// Returns the address that the coinbase at `height` pays the miner's reward to.
    fn new(
        net: &Network,
        height: Height,
        miner_params: &MinerParams,
    ) -> Result<Self, TransactionError> {
        match miner_params.addr() {
            MinerAddress::Unified {
                orchard,
                transparent,
                pq_transparent,
                ..
            } => {
                // Receivers are tried in `DataTypecode::preference_order`: Orchard, then the
                // transparent ones.
                let fallback = || Self::transparent(net, height, *transparent, *pq_transparent);
                // Orchard receivers are payable through Ironwood after NU6.3.
                // Earlier templates, miners whose Ironwood rewards are disabled, and
                // templates from an Ironwood freeze height use the next receiver, if present.
                let ironwood_frozen_from = miner_params
                    .shielded_pool_freezes()
                    .get(ShieldedPool::Ironwood)
                    .map(|freeze| freeze.height)
                    .filter(|freeze_height| height >= *freeze_height);
                let reward_address = if miner_params.ironwood_rewards()
                    && ironwood_frozen_from.is_none()
                    && NetworkUpgrade::current(net, height) >= NetworkUpgrade::Nu6_3
                {
                    orchard.map(Self::Ironwood).or_else(fallback)
                } else {
                    fallback()
                };

                reward_address.ok_or_else(|| {
                    TransactionError::CoinbaseConstruction(
                        if let Some(freeze_height) =
                            ironwood_frozen_from.filter(|_| orchard.is_some())
                        {
                            format!(
                            "the Ironwood pool is frozen from height {}, and the miner address \
                             has no transparent receiver the coinbase at height {} can pay. Use \
                             a unified address with a transparent receiver",
                            freeze_height.0, height.0
                        )
                        } else if pq_transparent.is_some() {
                            format!(
                                "Miner address has no receiver the coinbase at height {} can pay: \
                             a post-quantum receiver needs a v7 coinbase, from NU8",
                                height.0
                            )
                        } else {
                            "Miner address needs an Ironwood-compatible or transparent receiver; \
                         Sapling coinbase construction is not supported"
                                .to_string()
                        },
                    )
                })
            }
            MinerAddress::Sapling(_) => Err(TransactionError::CoinbaseConstruction(
                "Sapling coinbase construction is not supported; use a unified or \
                 transparent miner address"
                    .to_string(),
            )),
            MinerAddress::Transparent(addr) => Ok(Self::Transparent(*addr)),
            MinerAddress::Tex(_) => Err(TransactionError::CoinbaseConstruction(
                "Address not supported for miner rewards".to_string(),
            )),
        }
    }

    /// Returns the transparent receiver that the coinbase at `height` pays: the post-quantum
    /// (PQ) one in a v7 coinbase, from NU8, or else the legacy one.
    fn transparent(
        net: &Network,
        height: Height,
        transparent: Option<TransparentAddress>,
        pq_transparent: Option<PqLock>,
    ) -> Option<Self> {
        pq_transparent
            .filter(|_| coinbase_version_at(net, height) == TxVersion::V7)
            .map(Self::PqTransparent)
            .or_else(|| transparent.map(Self::Transparent))
    }
}

impl MinerAddress {
    /// Returns whether the coinbase at `height` can pay this address through a transparent
    /// receiver, which it pays when the Ironwood pool is frozen.
    pub fn has_transparent_coinbase_receiver_at(&self, net: &Network, height: Height) -> bool {
        match self {
            MinerAddress::Transparent(_) => true,
            MinerAddress::Unified {
                transparent,
                pq_transparent,
                ..
            } => MinerRewardAddress::transparent(net, height, *transparent, *pq_transparent)
                .is_some(),
            MinerAddress::Sapling(_) | MinerAddress::Tex(_) => false,
        }
    }
}

/// Returns whether building the coinbase at `height` for this miner creates a proof.
///
/// A proof takes seconds and several cores. Without one, the coinbase is built in well under
/// a millisecond. A miner address that no coinbase can pay needs no proof either: building
/// for it fails at once.
pub(crate) fn coinbase_needs_proof(
    net: &Network,
    height: Height,
    miner_params: &MinerParams,
) -> bool {
    matches!(
        MinerRewardAddress::new(net, height, miner_params),
        Ok(MinerRewardAddress::Ironwood(_))
    )
}

/// Returns the transaction version of the coinbase Zakura builds at `height`.
fn coinbase_version_at(net: &Network, height: Height) -> TxVersion {
    coinbase_version(
        BranchId::for_height(net, BlockHeight::from(height)),
        !net.lockbox_disbursements(height).is_empty(),
    )
}

/// Returns the transaction version of a coinbase under `branch`.
///
/// From NU8 the coinbase is a [ZIP 248] v7 transaction, whose coinbase bundle states the
/// block height and issuance. Wallets keep the oldest valid format for their own
/// transactions, but a coinbase is read by consensus rather than by other wallets.
///
/// A coinbase that pays a lockbox disbursement keeps the earlier format: ZIP 248
/// registers no bundle that pays out of the lockbox, so a v7 coinbase could not balance
/// the disbursement outputs. Today's only disbursement is at NU6.1 activation, which
/// precedes NU8.
///
/// [ZIP 248]: https://zips.z.cash/zip-0248
fn coinbase_version(branch: BranchId, pays_lockbox_disbursement: bool) -> TxVersion {
    if TxVersion::V7.valid_in_branch(branch) && !pays_lockbox_disbursement {
        TxVersion::V7
    } else {
        TxVersion::suggested_for_branch(branch)
    }
}

// The miner data a v7 coinbase carries is the data a pre-v7 coinbase pushes after the
// block height: the marker, separator, and user data, which always fit.
const _: () = assert!(
    crate::config::mining::ZAKURA_COINBASE_MARKER.len()
        + crate::config::mining::ZAKURA_COINBASE_SEPARATOR.len()
        + crate::config::mining::MAX_USER_COINBASE_DATA_LEN
        <= MAX_COINBASE_DATA_LEN
);

/// Fee-independent outputs that determine a coinbase transaction's shape.
struct CoinbasePlan {
    miner_reward_address: MinerRewardAddress,
    funding_stream_outputs: Vec<(Zatoshis, TransparentAddress)>,
    /// The number of lockboxes that the funding streams deposit into, each of which a v7
    /// coinbase states.
    lockbox_deposit_count: usize,
    /// The gateway the coinbase names in its last transparent output, if any.
    mesh_commitment: Option<MinerMeshCommitment>,
    /// The miner's poll response that a v7 coinbase carries in its coinbase bundle.
    miner_poll: Option<V7MinerPoll>,
}

impl CoinbasePlan {
    fn new(
        net: &Network,
        height: Height,
        miner_params: &MinerParams,
        block_subsidy: Amount<NonNegative>,
    ) -> Result<Self, TransactionError> {
        let miner_reward_address = MinerRewardAddress::new(net, height, miner_params)?;

        let funding_streams = funding_stream_values(height, net, block_subsidy)?;
        // ZIP 248 elides a zero deposit.
        let lockbox_deposit_count = funding_streams
            .iter()
            .filter(|(receiver, amount)| receiver.is_lockbox() && !amount.is_zero())
            .count();
        let mut funding_stream_outputs = funding_streams
            .into_iter()
            .filter_map(|(receiver, amount)| {
                Some((*funding_stream_address(height, net, receiver)?, amount))
            })
            .chain(net.lockbox_disbursements(height))
            .filter_map(|(addr, amount)| {
                Some((Zatoshis::try_from(amount).ok()?, addr.try_into().ok()?))
            })
            .collect::<Vec<_>>();

        funding_stream_outputs.sort_unstable();

        Ok(Self {
            miner_reward_address,
            funding_stream_outputs,
            lockbox_deposit_count,
            mesh_commitment: miner_params.mesh_commitment(),
            // Zakura does not answer miner polls yet.
            miner_poll: None,
        })
    }

    /// Returns exact sigops and a serialized-size upper bound that reserves the
    /// maximum coinbase input script.
    #[allow(clippy::unwrap_in_result)]
    fn resource_usage(
        &self,
        version: TxVersion,
        extra_null_data_len: Option<usize>,
    ) -> Result<CoinbaseResourceUsage, TransactionError> {
        const V4_FIXED_FIELDS_BYTES: usize = 16;
        const V5_AND_V6_FIXED_FIELDS_BYTES: usize = 20;
        // v7 has no common lock time. A coinbase has no transparent inputs, so it encodes none.
        const V7_FIXED_FIELDS_BYTES: usize = 16;
        const OUTPOINT_BYTES: usize = 36;
        const SEQUENCE_BYTES: usize = 4;
        const VALUE_BALANCE_BYTES: usize = 8;
        const ANCHOR_BYTES: usize = 32;
        const SIGNATURE_BYTES: usize = 64;

        let compact_size_bytes = |value| {
            CompactSizeMessage::try_from(value)
                .expect("coinbase component length fits in a network message")
                .zcash_serialized_size()
        };

        let max_coinbase_input_bytes = OUTPOINT_BYTES
            + compact_size_bytes(MAX_COINBASE_SCRIPT_LEN)
            + MAX_COINBASE_SCRIPT_LEN
            + SEQUENCE_BYTES;

        let mut transparent_outputs = self.funding_stream_outputs.clone();
        if let MinerRewardAddress::Transparent(addr) = self.miner_reward_address {
            transparent_outputs.push((Zatoshis::ZERO, addr));
        }

        let mut transparent_output_bytes = transparent_outputs
            .iter()
            .map(|(amount, addr)| {
                let output = TxOut::new(*amount, addr.script().into());
                let mut bytes = Vec::new();
                output
                    .write(&mut bytes)
                    .expect("serializing a transparent output to memory cannot fail");
                bytes.len()
            })
            .sum::<usize>();
        let mut transparent_output_count = transparent_outputs.len();
        if let Some(payload_len) = extra_null_data_len {
            // Exact serialized size of a zero-value OP_RETURN null-data output
            // (`OP_RETURN <push-opcode> <payload>`), matching `add_transparent_null_data_output`
            // (46 bytes for the 35-byte BPv1 commitment).
            let push_header_len = if payload_len <= 75 { 1 } else { 2 };
            let script_len = 1 + push_header_len + payload_len;
            transparent_output_bytes +=
                VALUE_BALANCE_BYTES + compact_size_bytes(script_len) + script_len;
            transparent_output_count += 1;
        }

        // The commitment is one more output. Its script holds no signature operation.
        let mesh_commitment_bytes = self
            .mesh_commitment
            .map(|commitment| commitment.to_output().zcash_serialized_size());
        transparent_output_count += usize::from(mesh_commitment_bytes.is_some());

        let transparent_output_bytes =
            transparent_output_bytes + mesh_commitment_bytes.unwrap_or(0);
        let transparent_bytes = compact_size_bytes(1)
            + max_coinbase_input_bytes
            + compact_size_bytes(transparent_output_count)
            + transparent_output_bytes;

        let orchard_proof_bytes = ::orchard::Proof::expected_proof_size(1);
        let orchard_bundle_bytes = compact_size_bytes(1)
            + ACTION_SIZE
            + 1
            + VALUE_BALANCE_BYTES
            + ANCHOR_BYTES
            + compact_size_bytes(orchard_proof_bytes)
            + orchard_proof_bytes
            + SIGNATURE_BYTES
            + SIGNATURE_BYTES;
        let (fixed_fields_bytes, transparent_bytes, shielded_bytes) = match version {
            TxVersion::V7 => {
                // A v7 coinbase has no coinbase input; its coinbase bundle carries the
                // height and miner data, and each bundle is a type-length-value entry.
                const BUNDLE_ID_BYTES: usize = 2;
                const VALUE_POOL_DELTA_BYTES: usize = BUNDLE_ID_BYTES + VALUE_BALANCE_BYTES;
                const SIGHASH_INFO_BYTES: usize = 2;
                let entry =
                    |payload: usize| BUNDLE_ID_BYTES + compact_size_bytes(payload) + payload;

                // The legacy input and output lists, then the PQ input and output lists. A
                // coinbase has no inputs, but the bundle still encodes the empty lists.
                let pq_output_count = usize::from(matches!(
                    self.miner_reward_address,
                    MinerRewardAddress::PqTransparent(_)
                ));
                let transparent_effects = compact_size_bytes(0)
                    + compact_size_bytes(transparent_output_count)
                    + transparent_output_bytes
                    + compact_size_bytes(0)
                    + compact_size_bytes(pq_output_count)
                    // A `u32` size always fits in `usize` on supported targets.
                    + pq_output_count * zakura_chain::transparent::PqOutput::SERIALIZED_SIZE as usize;
                const SIGNAL_BYTES: usize = 2;
                const POLL_DIGEST_BYTES: usize = 16;
                let signal_count = self
                    .miner_poll
                    .as_ref()
                    .map_or(0, |poll| poll.signals().len());
                let miner_poll_bytes = compact_size_bytes(signal_count)
                    + SIGNAL_BYTES * signal_count
                    + if signal_count > 0 {
                        POLL_DIGEST_BYTES
                    } else {
                        0
                    };
                // A registered `lockboxId` is below 253, so it encodes in one byte.
                const LOCKBOX_DEPOSIT_BYTES: usize = 1 + VALUE_BALANCE_BYTES;
                let coinbase_effects = 4
                    + VALUE_BALANCE_BYTES
                    + compact_size_bytes(self.lockbox_deposit_count)
                    + LOCKBOX_DEPOSIT_BYTES * self.lockbox_deposit_count
                    + compact_size_bytes(MAX_COINBASE_DATA_LEN)
                    + MAX_COINBASE_DATA_LEN
                    + miner_poll_bytes;
                let ironwood = matches!(self.miner_reward_address, MinerRewardAddress::Ironwood(_));
                let ironwood_effects = compact_size_bytes(1) + ACTION_SIZE + 1;
                let ironwood_auth = ANCHOR_BYTES
                    + compact_size_bytes(orchard_proof_bytes)
                    + orchard_proof_bytes
                    + 2 * (SIGHASH_INFO_BYTES + SIGNATURE_BYTES);

                // Transparent, coinbase, Ironwood and fee deltas.
                let deltas = compact_size_bytes(4) + 4 * VALUE_POOL_DELTA_BYTES;
                let effects = compact_size_bytes(3)
                    + entry(transparent_effects)
                    + entry(coinbase_effects)
                    + if ironwood { entry(ironwood_effects) } else { 0 };
                let auths = compact_size_bytes(1) + if ironwood { entry(ironwood_auth) } else { 0 };

                (V7_FIXED_FIELDS_BYTES, 0, deltas + effects + auths)
            }
            TxVersion::V6 => {
                let sapling = compact_size_bytes(0) + compact_size_bytes(0);
                let orchard = compact_size_bytes(0);
                let ironwood = match self.miner_reward_address {
                    MinerRewardAddress::Ironwood(_) => orchard_bundle_bytes,
                    _ => compact_size_bytes(0),
                };

                (
                    V5_AND_V6_FIXED_FIELDS_BYTES,
                    transparent_bytes,
                    sapling + orchard + ironwood,
                )
            }
            TxVersion::V5 => {
                let sapling = compact_size_bytes(0) + compact_size_bytes(0);
                let orchard = compact_size_bytes(0);

                (
                    V5_AND_V6_FIXED_FIELDS_BYTES,
                    transparent_bytes,
                    sapling + orchard,
                )
            }
            TxVersion::V4 => {
                let sapling = VALUE_BALANCE_BYTES + compact_size_bytes(0) + compact_size_bytes(0);
                let joinsplit_count = compact_size_bytes(0);

                (
                    V4_FIXED_FIELDS_BYTES,
                    transparent_bytes,
                    sapling + joinsplit_count,
                )
            }
            _ => {
                return Err(TransactionError::CoinbaseConstruction(format!(
                    "Block production does not support the {version:?} transaction format"
                )));
            }
        };

        let sigops = transparent_outputs
            .iter()
            .filter(|(_, addr)| matches!(addr, TransparentAddress::PublicKeyHash(_)))
            .count()
            .try_into()
            .expect("coinbase transparent output count fits in u32");
        let shielded_action_counts = match self.miner_reward_address {
            MinerRewardAddress::Ironwood(_) => ShieldedActionCounts {
                ironwood_actions: 1,
                ..Default::default()
            },
            MinerRewardAddress::Transparent(_) | MinerRewardAddress::PqTransparent(_) => {
                ShieldedActionCounts::default()
            }
        };

        Ok(CoinbaseResourceUsage {
            max_serialized_size: fixed_fields_bytes + transparent_bytes + shielded_bytes,
            sigops,
            shielded_action_counts,
        })
    }
}

impl TransactionTemplate<NegativeOrZero> {
    /// Returns the fee-independent [`CoinbaseResourceUsage`] without generating
    /// proofs.
    ///
    /// `extra_null_data_len` reserves space for one zero-value `OP_RETURN` output
    /// with that many payload bytes, such as the BPv1 commitment.
    pub(super) fn coinbase_resource_usage(
        net: &Network,
        height: Height,
        miner_params: &MinerParams,
        issuance_deficit: Option<Amount<NonNegative>>,
        extra_null_data_len: Option<usize>,
    ) -> Result<CoinbaseResourceUsage, TransactionError> {
        let block_subsidy = block_subsidy(height, net, issuance_deficit)?;
        let plan = CoinbasePlan::new(net, height, miner_params, block_subsidy)?;
        plan.resource_usage(coinbase_version_at(net, height), extra_null_data_len)
    }

    /// Constructs a transaction template for a coinbase transaction.
    ///
    /// `txs_fee` is the sum of all non-coinbase fees before the NSM contribution.
    /// `null_data_output` appends one zero-value `OP_RETURN` output with that payload,
    /// which BPv1 uses to commit `BP || 0x01 || C`.
    pub fn new_coinbase(
        net: &Network,
        height: Height,
        miner_params: &MinerParams,
        txs_fee: Amount<NonNegative>,
        nsm_value_balance: Option<Amount<NonNegative>>,
        null_data_output: Option<&[u8]>,
    ) -> Result<Self, TransactionError> {
        let block_subsidy = block_subsidy(height, net, nsm_value_balance)?;
        let plan = CoinbasePlan::new(net, height, miner_params, block_subsidy)?;
        let miner_fees = miner_fee_share(height, net, txs_fee);
        let miner_reward = miner_subsidy(height, net, block_subsidy)? + miner_fees;
        let miner_reward = Zatoshis::try_from(miner_reward?)?;

        let build_config = if coinbase_version_at(net, height) == TxVersion::V7 {
            let issuance = V7CoinbaseIssuance::new(height, net, block_subsidy, txs_fee)?;
            let lockbox_deposits = issuance
                .lockbox_deposits
                .iter()
                .map(|deposit| {
                    Ok(zcash_primitives::transaction::v7::LockboxDeposit {
                        lockbox_id: zcash_primitives::transaction::v7::LockboxId::new(
                            deposit.lockbox_id.id(),
                        )
                        .expect("issuance deposits only into registered lockboxes, whose identifiers are small"),
                        value: Zatoshis::try_from(deposit.value)?,
                    })
                })
                .collect::<Result<_, TransactionError>>()?;
            let mut config = V7CoinbaseConfig::new(
                Zatoshis::try_from(issuance.block_subsidy)?,
                lockbox_deposits,
                Zatoshis::try_from(issuance.fees)?,
            );
            config.coinbase_data = miner_params
                .data()
                .as_ref()
                .map(|data| data.value())
                .unwrap_or_default();
            config.miner_poll = plan.miner_poll.clone();
            BuildConfig::V7Coinbase(config)
        } else {
            BuildConfig::Coinbase {
                miner_data: miner_params.data().clone(),
            }
        };
        let mut builder = Builder::new(net, BlockHeight::from(height), build_config);

        let default_memo = MemoBytes::empty();
        let memo = miner_params.memo().unwrap_or(&default_memo);

        // Arms halo2's prepared commitment tables on the process-wide proving key
        // that `Builder::build_coinbase` below proves a shielded reward output with. The
        // prepared state is cached inside the key's params for the process
        // lifetime and repeat arming is free, so the first shielded coinbase pays
        // it once; without halo2's opt-in `orbits` feature it is a documented
        // no-op. Called only when a shielded reward output was actually added, so
        // transparent miners never force the expensive
        // proving-key build.
        let arm_shielded_reward_proving_key = || -> Result<(), TransactionError> {
            let branch = BranchId::for_height(net, BlockHeight::from(height));
            // Both pools share the circuit at every branch that supports them, so
            // the Orchard-pool mapping covers Ironwood rewards too (this mirrors
            // the derivation in `Builder::build_coinbase`).
            if let Some(version) = bundle_version_for_branch(branch, ::orchard::ValuePool::Orchard)
            {
                let prepared = cached_orchard_proving_key(version.circuit_version())
                    .map_err(|error| {
                        TransactionError::CoinbaseConstruction(format!(
                            "Failed to prepare shielded reward proving key: {error}"
                        ))
                    })?
                    .prepare_proving();
                tracing::debug!(
                    ?height,
                    prepared,
                    "armed the coinbase proving key's prepared commitment tables",
                );
            }
            Ok(())
        };

        match plan.miner_reward_address {
            MinerRewardAddress::Ironwood(addr) => {
                builder
                    .add_ironwood_output::<String>(
                        Some(::orchard::keys::OutgoingViewingKey::from([0u8; 32])),
                        addr,
                        miner_reward,
                        memo.clone(),
                    )
                    .map_err(|error| {
                        TransactionError::CoinbaseConstruction(format!(
                            "Failed to add Ironwood output: {error}"
                        ))
                    })?;
                arm_shielded_reward_proving_key()?;
            }
            MinerRewardAddress::Transparent(addr) => {
                builder.add_transparent_output(&addr, miner_reward)?;
            }
            MinerRewardAddress::PqTransparent(lock) => {
                builder
                    .add_transparent_pq_output::<String>(
                        lock.parameters.into(),
                        &lock.commitment,
                        miner_reward,
                    )
                    .map_err(|error| {
                        TransactionError::CoinbaseConstruction(format!(
                            "Failed to add post-quantum output: {error}"
                        ))
                    })?;
            }
        }

        for (fs_amount, fs_addr) in plan.funding_stream_outputs {
            builder.add_transparent_output(&fs_addr, fs_amount)?;
        }

        if let Some(null_data) = null_data_output {
            builder
                .add_transparent_null_data_output::<String>(null_data)
                .map_err(|error| {
                    TransactionError::CoinbaseConstruction(format!(
                        "Failed to add transparent null-data output: {error}"
                    ))
                })?;
        }

        if let Some(commitment) = plan.mesh_commitment {
            builder
                .add_transparent_null_data_output::<String>(&commitment.payload())
                .map_err(|error| {
                    TransactionError::CoinbaseConstruction(format!(
                        "Failed to add the miner mesh commitment: {error}"
                    ))
                })?;
        }

        let build_result =
            builder.build_coinbase(rand_10::rng(), &NoSaplingProver, &NoSaplingProver)?;

        let tx = build_result.transaction();
        let mut data = vec![];
        tx.write(&mut data)?;

        Ok(Self {
            data: data.into(),
            hash: tx.txid().as_ref().into(),
            auth_digest: tx.auth_commitment().as_ref().try_into()?,
            depends: Vec::new(),
            fee: (-miner_fees).constrain()?,
            sigops: tx.sigops(),
            required: true,
            parsed: CachedParsedTx::default(),
        })
    }
}

/// A Transaction object as returned by `getrawtransaction` and `getblock` RPC
/// requests.
#[allow(clippy::too_many_arguments)]
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct TransactionObject {
    /// Whether specified block is in the active chain or not (only present with
    /// explicit "blockhash" argument)
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) in_active_chain: Option<bool>,
    /// The raw transaction, encoded as hex bytes.
    #[serde(with = "crate::methods::hex_data")]
    #[getset(get = "pub")]
    pub(crate) hex: SerializedTransaction,
    /// The height of the block in the best chain that contains the tx, -1 if
    /// it's in a side chain block, or `None` if the tx is in the mempool.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) height: Option<i32>,
    /// The height diff between the block containing the tx and the best chain
    /// tip + 1, 0 if it's in a side chain, or `None` if the tx is in the
    /// mempool.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) confirmations: Option<i64>,

    /// Transparent inputs of the transaction.
    #[serde(rename = "vin")]
    #[getset(get = "pub")]
    pub(crate) inputs: Vec<Input>,

    /// Transparent outputs of the transaction.
    #[serde(rename = "vout")]
    #[getset(get = "pub")]
    pub(crate) outputs: Vec<Output>,

    /// Post-quantum (PQ) transparent inputs of a v7 transaction, in encoding order,
    /// omitted when the transaction has none.
    #[serde(rename = "pqvin", default, skip_serializing_if = "Vec::is_empty")]
    #[new(default)]
    #[getset(get = "pub")]
    pub(crate) pq_inputs: Vec<PqInput>,

    /// Post-quantum (PQ) transparent outputs of a v7 transaction, in encoding order,
    /// omitted when the transaction has none.
    #[serde(rename = "pqvout", default, skip_serializing_if = "Vec::is_empty")]
    #[new(default)]
    #[getset(get = "pub")]
    pub(crate) pq_outputs: Vec<PqOutput>,

    /// Sapling spends of the transaction.
    #[serde(rename = "vShieldedSpend")]
    #[getset(get = "pub")]
    pub(crate) shielded_spends: Vec<ShieldedSpend>,

    /// Sapling outputs of the transaction.
    #[serde(rename = "vShieldedOutput")]
    #[getset(get = "pub")]
    pub(crate) shielded_outputs: Vec<ShieldedOutput>,

    /// Transparent outputs of the transaction.
    #[serde(rename = "vjoinsplit")]
    #[getset(get = "pub")]
    pub(crate) joinsplits: Vec<JoinSplit>,

    /// Sapling binding signature of the transaction.
    #[serde(
        skip_serializing_if = "Option::is_none",
        with = "opthex",
        default,
        rename = "bindingSig"
    )]
    #[getset(get_copy = "pub")]
    pub(crate) binding_sig: Option<[u8; 64]>,

    /// JoinSplit public key of the transaction.
    #[serde(
        skip_serializing_if = "Option::is_none",
        with = "opthex",
        default,
        rename = "joinSplitPubKey"
    )]
    #[getset(get_copy = "pub")]
    pub(crate) joinsplit_pub_key: Option<[u8; 32]>,

    /// JoinSplit signature of the transaction.
    #[serde(
        skip_serializing_if = "Option::is_none",
        with = "opthex",
        default,
        rename = "joinSplitSig"
    )]
    #[getset(get_copy = "pub")]
    pub(crate) joinsplit_sig: Option<[u8; transaction::JoinSplitSig::BYTE_SIZE]>,

    /// Orchard actions of the transaction.
    #[serde(rename = "orchard", skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    pub(crate) orchard: Option<Orchard>,

    /// Ironwood actions of the transaction, omitted when the transaction has no
    /// Ironwood shielded data.
    #[serde(rename = "ironwood", skip_serializing_if = "Option::is_none")]
    #[new(default)]
    #[getset(get = "pub")]
    pub(crate) ironwood: Option<Orchard>,

    /// The value pool deltas of a v7 transaction ([ZIP 248]), in encoding order, omitted
    /// for earlier versions.
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    #[serde(rename = "valuePoolDeltas", skip_serializing_if = "Option::is_none")]
    #[new(default)]
    #[getset(get = "pub")]
    pub(crate) value_pool_deltas: Option<Vec<ValuePoolDelta>>,

    /// The coinbase bundle of a v7 coinbase transaction ([ZIP 248]), omitted otherwise.
    ///
    /// A v7 coinbase transaction has no coinbase input, so its `vin` holds no
    /// `coinbase` entry: the block height and miner data are stated here instead.
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    #[serde(rename = "coinbase", skip_serializing_if = "Option::is_none")]
    #[new(default)]
    #[getset(get = "pub")]
    pub(crate) coinbase_bundle: Option<CoinbaseBundleObject>,

    /// The net value of Sapling Spends minus Outputs in ZEC
    #[serde(rename = "valueBalance", skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) value_balance: Option<f64>,

    /// The net value of Sapling Spends minus Outputs in zatoshis
    #[serde(rename = "valueBalanceZat", skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) value_balance_zat: Option<i64>,

    /// The size of the transaction in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) size: Option<i64>,

    /// The time the transaction was included in a block.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) time: Option<i64>,

    /// The transaction identifier, encoded as hex bytes.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    pub txid: transaction::Hash,

    /// The transaction's auth digest. For pre-v5 transactions this will be
    /// ffff..ffff
    #[serde(
        rename = "authdigest",
        with = "opthex",
        skip_serializing_if = "Option::is_none",
        default
    )]
    #[getset(get_copy = "pub")]
    pub(crate) auth_digest: Option<transaction::AuthDigest>,

    /// Whether the overwintered flag is set
    #[getset(get_copy = "pub")]
    pub(crate) overwintered: bool,

    /// The version of the transaction.
    #[getset(get_copy = "pub")]
    pub(crate) version: u32,

    /// The version group ID.
    #[serde(
        rename = "versiongroupid",
        with = "opthex",
        skip_serializing_if = "Option::is_none",
        default
    )]
    #[getset(get = "pub")]
    pub(crate) version_group_id: Option<Vec<u8>>,

    /// The lock time
    #[serde(rename = "locktime")]
    #[getset(get_copy = "pub")]
    pub(crate) lock_time: u32,

    /// The block height after which the transaction expires.
    /// Included for Overwinter+ transactions (matching zcashd), omitted for V1/V2.
    /// See: <https://github.com/zcash/zcash/blob/v6.11.0/src/rpc/rawtransaction.cpp#L224-L226>
    #[serde(rename = "expiryheight", skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) expiry_height: Option<Height>,

    /// The block hash
    #[serde(
        rename = "blockhash",
        with = "opthex",
        skip_serializing_if = "Option::is_none",
        default
    )]
    #[getset(get_copy = "pub")]
    pub(crate) block_hash: Option<block::Hash>,

    /// The block height after which the transaction expires
    #[serde(rename = "blocktime", skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    pub(crate) block_time: Option<i64>,
}

/// The transparent input of a transaction.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum Input {
    /// A coinbase input.
    Coinbase {
        /// The coinbase scriptSig as hex.
        #[serde(with = "crate::methods::hex_data")]
        coinbase: Vec<u8>,
        /// The script sequence number.
        sequence: u32,
    },
    /// A non-coinbase input.
    NonCoinbase {
        /// The transaction id.
        txid: String,
        /// The vout index.
        vout: u32,
        /// The script.
        #[serde(rename = "scriptSig")]
        script_sig: ScriptSig,
        /// The script sequence number.
        sequence: u32,
        /// The value of the output being spent in ZEC.
        #[serde(skip_serializing_if = "Option::is_none")]
        value: Option<f64>,
        /// The value of the output being spent, in zats, named to match zcashd.
        #[serde(rename = "valueSat", skip_serializing_if = "Option::is_none")]
        value_zat: Option<i64>,
        /// The address of the output being spent.
        #[serde(skip_serializing_if = "Option::is_none")]
        address: Option<String>,
    },
}

/// The transparent output of a transaction.
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct Output {
    /// The value in ZEC.
    #[getset(get_copy = "pub")]
    value: f64,
    /// The value in zats.
    #[serde(rename = "valueZat")]
    #[getset(get_copy = "pub")]
    value_zat: i64,
    /// index.
    #[getset(get_copy = "pub")]
    n: u32,
    /// The scriptPubKey.
    #[serde(rename = "scriptPubKey")]
    #[getset(get = "pub")]
    script_pub_key: ScriptPubKey,
}

/// A post-quantum (PQ) transparent input of a v7 transaction.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters)]
pub struct PqInput {
    /// The id of the transaction that created the spent PQ output.
    #[getset(get = "pub")]
    txid: String,
    /// The output index of the spent PQ output.
    #[getset(get_copy = "pub")]
    vout: u32,
    /// The script that the input's authorizing data carries. Under shared authorization,
    /// every input after the first carries an empty script.
    #[serde(rename = "scriptSig")]
    #[getset(get = "pub")]
    script_sig: PqScriptSig,
    /// How the input is authorized: `"individual"` (sighash variant 0) when it carries
    /// its own script and signatures, or `"shared"` (sighash variant 1) when the first PQ
    /// input's script and signatures authorize every PQ input of the transaction. Output
    /// from a node that predates the field omits it, and could only have shown individual
    /// authorization, so a missing field reads as `"individual"`.
    #[serde(rename = "sighashVariant", default)]
    #[getset(get_copy = "pub")]
    sighash_variant: PqSighashVariant,
    /// The input's sequence number.
    #[getset(get_copy = "pub")]
    sequence: u32,
}

impl PqInput {
    fn from_input(
        input: &zakura_chain::transparent::PqInput,
        sighash_variant: zakura_chain::transparent::PqSighashVariant,
    ) -> Self {
        Self {
            txid: input.outpoint.hash.encode_hex(),
            vout: input.outpoint.index,
            script_sig: PqScriptSig {
                hex: input.unlock_script.clone(),
            },
            sighash_variant: sighash_variant.into(),
            sequence: input.sequence,
        }
    }
}

/// How a post-quantum (PQ) input is authorized, as the RPC shows it.
///
/// Later node versions may show variants this one does not know, so the enum is
/// non-exhaustive and reads every name it does not know as [`PqSighashVariant::Unknown`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum PqSighashVariant {
    /// Sighash variant 0: the input carries its own script and signatures.
    #[default]
    Individual,
    /// Sighash variant 1: the first PQ input's script and signatures authorize every PQ
    /// input of the transaction.
    Shared,
    /// A variant this node does not know, or a name this client does not know. Validation
    /// rejects such a transaction, and the RPC never calls it individual or shared.
    #[serde(other)]
    Unknown,
}

impl From<zakura_chain::transparent::PqSighashVariant> for PqSighashVariant {
    fn from(variant: zakura_chain::transparent::PqSighashVariant) -> Self {
        match variant {
            zakura_chain::transparent::PqSighashVariant::Individual => Self::Individual,
            zakura_chain::transparent::PqSighashVariant::Shared => Self::Shared,
            _ => Self::Unknown,
        }
    }
}

/// The scriptSig of a post-quantum (PQ) input.
///
/// It has no `asm`: the asm renderer rejects pushes over 520 bytes, and every PQ
/// signature is larger.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters)]
pub struct PqScriptSig {
    /// The hex.
    #[getset(get = "pub")]
    hex: Script,
}

/// A post-quantum (PQ) transparent output of a v7 transaction.
///
/// A PQ output has no script. It names a parameter set and commits to the script that
/// may spend it.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters)]
pub struct PqOutput {
    /// The value in ZEC.
    #[getset(get_copy = "pub")]
    value: f64,
    /// The value in zats.
    #[serde(rename = "valueZat")]
    #[getset(get_copy = "pub")]
    value_zat: i64,
    /// The output index, which follows the legacy outputs: PQ output `j` of a
    /// transaction with `k` legacy outputs has the index `k + j`.
    #[getset(get_copy = "pub")]
    n: u32,
    /// The name of the parameter set that the output's header selects, eg `bonsai`.
    #[serde(rename = "parameterSet")]
    #[getset(get = "pub")]
    parameter_set: String,
    /// The output's format byte.
    #[getset(get_copy = "pub")]
    format: u8,
    /// The output's scheme byte.
    #[getset(get_copy = "pub")]
    scheme: u8,
    /// The commitment to the script that may spend the output, as hex.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    commitment: [u8; zakura_chain::transparent::PQ_COMMITMENT_BYTES],
}

impl PqOutput {
    fn from_output(output: &zakura_chain::transparent::PqOutput, n: u32) -> Self {
        let parameters = output.lock.parameters;
        Self {
            value: Zec::from(output.value).lossy_zec(),
            value_zat: output.value.zatoshis(),
            n,
            parameter_set: match parameters {
                zakura_chain::transparent::PqParameters::Bonsai => "bonsai",
            }
            .to_string(),
            format: parameters.format(),
            scheme: parameters.scheme(),
            commitment: output.lock.commitment,
        }
    }
}

/// The output object returned by `gettxout` RPC requests.
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct OutputObject {
    /// The best chain tip hash, hex-encoded.
    #[serde(rename = "bestblock")]
    #[getset(get = "pub")]
    best_block: String,
    /// The number of confirmations for this output.
    #[getset(get_copy = "pub")]
    confirmations: u32,
    /// The value of this output in ZEC.
    #[getset(get_copy = "pub")]
    value: f64,
    /// The locking script for this output.
    #[serde(rename = "scriptPubKey")]
    #[getset(get = "pub")]
    script_pub_key: ScriptPubKey,
    /// The version of the transaction containing this output.
    #[getset(get_copy = "pub")]
    version: u32,
    /// Whether the output was created by a coinbase transaction.
    #[getset(get_copy = "pub")]
    coinbase: bool,
}
impl OutputObject {
    pub fn from_output(
        output: &zakura_chain::transparent::Output,
        best_block: String,
        confirmations: u32,
        version: u32,
        coinbase: bool,
        network: &Network,
    ) -> Self {
        let lock_script = &output.lock_script;
        let addresses = output.address(network).map(|addr| vec![addr.to_string()]);
        let req_sigs = addresses.as_ref().map(|a| a.len() as u32);

        // Copy the script bytes once for both `asm` and `type`.
        let code = zcash_script::script::Code(lock_script.as_raw_bytes().to_vec());

        let script_pub_key = ScriptPubKey::new(
            code.to_asm(false),
            lock_script.clone(),
            req_sigs,
            code.to_component()
                .ok()
                .and_then(|c| c.refine().ok())
                .and_then(|component| zcash_script::solver::standard(&component))
                .map(|kind| match kind {
                    zcash_script::solver::ScriptKind::PubKeyHash { .. } => "pubkeyhash",
                    zcash_script::solver::ScriptKind::ScriptHash { .. } => "scripthash",
                    zcash_script::solver::ScriptKind::MultiSig { .. } => "multisig",
                    zcash_script::solver::ScriptKind::NullData { .. } => "nulldata",
                    zcash_script::solver::ScriptKind::PubKey { .. } => "pubkey",
                })
                .unwrap_or("nonstandard")
                .to_string(),
            addresses,
        );

        Self {
            best_block,
            confirmations,
            value: crate::methods::types::zec::Zec::from(output.value()).lossy_zec(),
            script_pub_key,
            version,
            coinbase,
        }
    }
}

/// The scriptPubKey of a transaction output.
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct ScriptPubKey {
    /// the asm.
    #[getset(get = "pub")]
    asm: String,
    /// the hex.
    #[serde(with = "hex")]
    #[getset(get = "pub")]
    hex: Script,
    /// The required sigs.
    #[serde(rename = "reqSigs")]
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    req_sigs: Option<u32>,
    /// The type, eg 'pubkeyhash'.
    #[getset(get = "pub")]
    r#type: String,
    /// The addresses.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    addresses: Option<Vec<String>>,
}

/// The scriptSig of a transaction input.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, new)]
pub struct ScriptSig {
    /// The asm.
    #[getset(get = "pub")]
    asm: String,
    /// The hex.
    #[getset(get = "pub")]
    hex: Script,
}

/// A Sprout JoinSplit of a transaction.
#[allow(clippy::too_many_arguments)]
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct JoinSplit {
    /// Public input value in ZEC.
    #[serde(rename = "vpub_old")]
    #[getset(get_copy = "pub")]
    old_public_value: f64,
    /// Public input value in zatoshis.
    #[serde(rename = "vpub_oldZat")]
    #[getset(get_copy = "pub")]
    old_public_value_zat: i64,
    /// Public input value in ZEC.
    #[serde(rename = "vpub_new")]
    #[getset(get_copy = "pub")]
    new_public_value: f64,
    /// Public input value in zatoshis.
    #[serde(rename = "vpub_newZat")]
    #[getset(get_copy = "pub")]
    new_public_value_zat: i64,
    /// Merkle root of the Sprout note commitment tree.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    anchor: [u8; 32],
    /// The nullifier of the input notes.
    #[serde(
        serialize_with = "crate::methods::hex_serde::serialize_vec",
        deserialize_with = "crate::methods::hex_serde::deserialize_vec"
    )]
    #[getset(get = "pub")]
    nullifiers: Vec<[u8; 32]>,
    /// The commitments of the output notes.
    #[serde(
        serialize_with = "crate::methods::hex_serde::serialize_vec",
        deserialize_with = "crate::methods::hex_serde::deserialize_vec"
    )]
    #[getset(get = "pub")]
    commitments: Vec<[u8; 32]>,
    /// The onetime public key used to encrypt the ciphertexts
    #[serde(rename = "onetimePubKey")]
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    one_time_pubkey: [u8; 32],
    /// The random seed
    #[serde(rename = "randomSeed")]
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    random_seed: [u8; 32],
    /// The input notes MACs.
    #[serde(
        serialize_with = "crate::methods::hex_serde::serialize_vec",
        deserialize_with = "crate::methods::hex_serde::deserialize_vec"
    )]
    #[getset(get = "pub")]
    macs: Vec<[u8; 32]>,
    /// A zero-knowledge proof using the Sprout circuit.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get = "pub")]
    proof: Vec<u8>,
    /// The output notes ciphertexts.
    #[serde(
        serialize_with = "crate::methods::hex_serde::serialize_vec",
        deserialize_with = "crate::methods::hex_serde::deserialize_vec"
    )]
    #[getset(get = "pub")]
    ciphertexts: Vec<Vec<u8>>,
}

/// A Sapling spend of a transaction.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, CopyGetters, new)]
pub struct ShieldedSpend {
    /// Value commitment to the input note.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    cv: ValueCommitment,
    /// Merkle root of the Sapling note commitment tree.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    anchor: [u8; 32],
    /// The nullifier of the input note.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    nullifier: [u8; 32],
    /// The randomized public key for spendAuthSig.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    rk: [u8; 32],
    /// A zero-knowledge proof using the Sapling Spend circuit.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    proof: [u8; 192],
    /// A signature authorizing this Spend.
    #[serde(
        rename = "spendAuthSig",
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    spend_auth_sig: [u8; 64],
}

/// A Sapling output of a transaction.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, CopyGetters, new)]
pub struct ShieldedOutput {
    /// Value commitment to the input note.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    cv: ValueCommitment,
    /// The u-coordinate of the note commitment for the output note.
    #[serde(
        rename = "cmu",
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    cm_u: [u8; 32],
    /// A Jubjub public key.
    #[serde(
        rename = "ephemeralKey",
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    ephemeral_key: [u8; 32],
    /// The output note encrypted to the recipient.
    #[serde(rename = "encCiphertext", with = "arrayhex")]
    #[getset(get_copy = "pub")]
    enc_ciphertext: [u8; 580],
    /// A ciphertext enabling the sender to recover the output note.
    #[serde(
        rename = "outCiphertext",
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    out_ciphertext: [u8; 80],
    /// A zero-knowledge proof using the Sapling Output circuit.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    proof: [u8; 192],
}

/// An entry of a v7 transaction's `mValuePoolDeltas`: one bundle's net change to the
/// transparent transaction value pool.
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct ValuePoolDelta {
    /// The bundle type.
    #[serde(rename = "bundleType")]
    #[getset(get_copy = "pub")]
    bundle_type: u32,
    /// The bundle variant.
    #[serde(rename = "bundleVariant")]
    #[getset(get_copy = "pub")]
    bundle_variant: u32,
    /// The delta in ZEC.
    #[getset(get_copy = "pub")]
    value: f64,
    /// The delta in zatoshis.
    #[serde(rename = "valueZat")]
    #[getset(get_copy = "pub")]
    value_zat: i64,
}

impl ValuePoolDelta {
    fn from_delta(bundle: transaction::v7::BundleKind, value: Amount<NegativeAllowed>) -> Self {
        let (bundle_type, bundle_variant) = bundle.id();
        Self {
            bundle_type,
            bundle_variant,
            value: Zec::from(value).lossy_zec(),
            value_zat: value.zatoshis(),
        }
    }
}

/// The coinbase bundle of a v7 coinbase transaction.
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct CoinbaseBundleObject {
    /// The height of the block the transaction is mined in.
    #[serde(rename = "blockHeight")]
    #[getset(get_copy = "pub")]
    block_height: Height,
    /// The block subsidy in ZEC.
    #[serde(rename = "blockSubsidy")]
    #[getset(get_copy = "pub")]
    block_subsidy: f64,
    /// The block subsidy in zatoshis.
    #[serde(rename = "blockSubsidyZat")]
    #[getset(get_copy = "pub")]
    block_subsidy_zat: i64,
    /// The parts of the block subsidy deposited into each lockbox, in ascending order of
    /// lockbox identifier.
    #[serde(rename = "lockboxDeposits")]
    #[getset(get = "pub")]
    lockbox_deposits: Vec<LockboxDeposit>,
    /// The data chosen by the miner, as hex.
    #[serde(rename = "coinbaseData", with = "crate::methods::hex_data")]
    #[getset(get = "pub")]
    coinbase_data: Vec<u8>,
    /// The miner's poll response, if any.
    #[serde(rename = "minerPoll", skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    miner_poll: Option<MinerPoll>,
}

/// A v7 coinbase bundle's deposit into one lockbox.
#[derive(
    Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct LockboxDeposit {
    /// The lockbox identifier from the ZIP 248 Lockbox Identifier Registry.
    #[serde(rename = "lockboxId")]
    #[getset(get_copy = "pub")]
    lockbox_id: u32,
    /// The deposit in ZEC.
    #[getset(get_copy = "pub")]
    value: f64,
    /// The deposit in zatoshis.
    #[serde(rename = "valueZat")]
    #[getset(get_copy = "pub")]
    value_zat: i64,
}

/// A miner's response to a poll, in a v7 coinbase bundle.
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct MinerPoll {
    /// The digest identifying the poll, as hex.
    #[serde(rename = "pollDigest", with = "hex")]
    #[getset(get_copy = "pub")]
    poll_digest: [u8; 16],
    /// The signals, in ascending order of signal code.
    #[getset(get = "pub")]
    signals: Vec<MinerSignal>,
}

/// One signal of a miner's poll response.
#[derive(
    Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct MinerSignal {
    /// The subject of the signal.
    #[serde(rename = "signalCode")]
    #[getset(get_copy = "pub")]
    signal_code: u8,
    /// The miner's level of support for the subject.
    #[serde(rename = "levelOfSupport")]
    #[getset(get_copy = "pub")]
    level_of_support: u8,
}

impl CoinbaseBundleObject {
    fn from_bundle(bundle: &transaction::v7::CoinbaseBundle) -> Self {
        Self {
            block_height: bundle.height(),
            block_subsidy: Zec::from(bundle.block_subsidy()).lossy_zec(),
            block_subsidy_zat: bundle.block_subsidy().zatoshis(),
            lockbox_deposits: bundle
                .lockbox_deposits()
                .iter()
                .map(|deposit| LockboxDeposit {
                    lockbox_id: deposit.lockbox_id.id(),
                    value: Zec::from(deposit.value).lossy_zec(),
                    value_zat: deposit.value.zatoshis(),
                })
                .collect(),
            coinbase_data: bundle.coinbase_data().to_vec(),
            miner_poll: bundle.miner_poll().map(|poll| MinerPoll {
                poll_digest: *poll.poll_digest(),
                signals: poll
                    .signals()
                    .iter()
                    .map(|signal| MinerSignal {
                        signal_code: signal.signal_code,
                        level_of_support: signal.level_of_support,
                    })
                    .collect(),
            }),
        }
    }
}

/// Object with Orchard or Ironwood action information.
#[derive(
    Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct Orchard {
    /// Array of Orchard or Ironwood actions.
    #[getset(get = "pub")]
    actions: Vec<OrchardAction>,
    /// The net value of Orchard or Ironwood actions in ZEC.
    #[serde(rename = "valueBalance")]
    #[getset(get_copy = "pub")]
    value_balance: f64,
    /// The net value of Orchard or Ironwood actions in zatoshis.
    #[serde(rename = "valueBalanceZat")]
    #[getset(get_copy = "pub")]
    value_balance_zat: i64,
    /// The flags.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    flags: Option<OrchardFlags>,
    /// A root of the Orchard or Ironwood note commitment tree at some block height in the past.
    #[serde(
        default,
        serialize_with = "crate::methods::hex_serde::serialize_option",
        deserialize_with = "crate::methods::hex_serde::deserialize_option"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get_copy = "pub")]
    anchor: Option<[u8; 32]>,
    /// Encoding of aggregated zk-SNARK proofs for Orchard or Ironwood actions.
    #[serde(
        default,
        serialize_with = "crate::methods::hex_serde::serialize_option",
        deserialize_with = "crate::methods::hex_serde::deserialize_option"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    proof: Option<Vec<u8>>,
    /// An Orchard or Ironwood binding signature on the SIGHASH transaction hash.
    #[serde(rename = "bindingSig")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(
        default,
        serialize_with = "crate::methods::hex_serde::serialize_option",
        deserialize_with = "crate::methods::hex_serde::deserialize_option"
    )]
    #[getset(get_copy = "pub")]
    binding_sig: Option<[u8; 64]>,
}

/// Object with Orchard or Ironwood flag information.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, CopyGetters, new)]
pub struct OrchardFlags {
    /// Whether Orchard or Ironwood outputs are enabled.
    #[serde(rename = "enableOutputs")]
    #[getset(get_copy = "pub")]
    enable_outputs: bool,
    /// Whether Orchard or Ironwood spends are enabled.
    #[serde(rename = "enableSpends")]
    #[getset(get_copy = "pub")]
    enable_spends: bool,
    /// Whether Ironwood cross-address transfers are enabled.
    ///
    /// This field is only serialized for Ironwood bundles.
    #[serde(
        rename = "enableCrossAddress",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[getset(get_copy = "pub")]
    #[new(default)]
    enable_cross_address: Option<bool>,
}

impl OrchardFlags {
    /// Returns a copy of these flags with the Ironwood cross-address flag set.
    pub fn with_cross_address(mut self, enable_cross_address: bool) -> Self {
        self.enable_cross_address = Some(enable_cross_address);
        self
    }
}

/// The Orchard or Ironwood action of a transaction.
#[allow(clippy::too_many_arguments)]
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, CopyGetters, new)]
pub struct OrchardAction {
    /// A value commitment to the net value of the input note minus the output note.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    cv: [u8; 32],
    /// The nullifier of the input note.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    nullifier: [u8; 32],
    /// The randomized validating key for spendAuthSig.
    #[serde(
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    rk: [u8; 32],
    /// The x-coordinate of the note commitment for the output note.
    #[serde(
        rename = "cmx",
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    cm_x: [u8; 32],
    /// An encoding of an ephemeral Pallas public key.
    #[serde(
        rename = "ephemeralKey",
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    ephemeral_key: [u8; 32],
    /// The output note encrypted to the recipient.
    #[serde(rename = "encCiphertext", with = "arrayhex")]
    #[getset(get_copy = "pub")]
    enc_ciphertext: [u8; 580],
    /// A ciphertext enabling the sender to recover the output note.
    #[serde(
        rename = "spendAuthSig",
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    spend_auth_sig: [u8; 64],
    /// A signature authorizing the spend in this Action.
    #[serde(
        rename = "outCiphertext",
        serialize_with = "crate::methods::hex_data::serialize",
        deserialize_with = "hex::deserialize"
    )]
    #[getset(get_copy = "pub")]
    out_ciphertext: [u8; 80],
    /// The opaque payload of this action, present only in the opaque payload variant of the
    /// v7 Ironwood bundle. Entries share a length of 0 to 2,048 bytes. An empty
    /// entry is the empty hex string, while the base variant omits this field.
    #[serde(
        rename = "opaquePayload",
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::methods::hex_serde::serialize_option",
        deserialize_with = "crate::methods::hex_serde::deserialize_option"
    )]
    #[new(default)]
    opaque_payload: Option<Vec<u8>>,
}

impl Orchard {
    fn from_orchard_shielded_data(
        shielded_data: Option<&orchard::ShieldedData>,
        value_balance: Amount<NegativeAllowed>,
    ) -> Self {
        Self::from_shielded_data(shielded_data, value_balance, false, None)
    }

    fn from_ironwood_shielded_data(
        shielded_data: &orchard::ShieldedData,
        value_balance: Amount<NegativeAllowed>,
    ) -> Self {
        Self::from_shielded_data(
            Some(shielded_data),
            value_balance,
            true,
            shielded_data.opaque_payloads(),
        )
    }

    fn from_shielded_data(
        shielded_data: Option<&orchard::ShieldedData>,
        value_balance: Amount<NegativeAllowed>,
        include_cross_address_flag: bool,
        payloads: Option<&orchard::OpaquePayloads>,
    ) -> Self {
        Self {
            actions: shielded_data.map_or_else(Vec::new, |data| {
                let mut opaque_payloads = payloads.map(orchard::OpaquePayloads::payloads);
                data.actions
                    .iter()
                    .map(|authorized_action| {
                        let action = OrchardAction::from_authorized_action(
                            &authorized_action.action,
                            authorized_action.spend_auth_sig.into(),
                        );
                        // A decoded bundle has one opaque payload per action, or none.
                        match opaque_payloads.as_mut().and_then(Iterator::next) {
                            Some(entry) => action.with_opaque_payload(entry.to_vec()),
                            None => action,
                        }
                    })
                    .collect()
            }),
            value_balance: Zec::from(value_balance).lossy_zec(),
            value_balance_zat: value_balance.zatoshis(),
            flags: shielded_data.map(|data| {
                let flags = OrchardFlags::new(
                    data.flags.contains(orchard::Flags::ENABLE_OUTPUTS),
                    data.flags.contains(orchard::Flags::ENABLE_SPENDS),
                );

                if include_cross_address_flag {
                    flags.with_cross_address(
                        data.flags.contains(orchard::Flags::ENABLE_CROSS_ADDRESS),
                    )
                } else {
                    flags
                }
            }),
            anchor: shielded_data.map(|data| data.shared_anchor.bytes_in_display_order()),
            proof: shielded_data.map(|data| data.proof.bytes_in_display_order()),
            binding_sig: shielded_data.map(|data| data.binding_sig.into()),
        }
    }
}

impl OrchardAction {
    fn from_authorized_action(action: &orchard::Action, spend_auth_sig: [u8; 64]) -> Self {
        let cv: [u8; 32] = action.cv.into();
        let nullifier: [u8; 32] = action.nullifier.into();
        let rk: [u8; 32] = action.rk.into();
        let cm_x: [u8; 32] = action.cm_x.into();
        let ephemeral_key: [u8; 32] = action.ephemeral_key.into();
        let enc_ciphertext: [u8; 580] = action.enc_ciphertext.into();
        let out_ciphertext: [u8; 80] = action.out_ciphertext.into();

        OrchardAction {
            cv,
            nullifier,
            rk,
            cm_x,
            ephemeral_key,
            enc_ciphertext,
            spend_auth_sig,
            out_ciphertext,
            opaque_payload: None,
        }
    }

    /// Returns the opaque payload of this action, if its bundle is the opaque payload variant
    /// of the v7 Ironwood bundle.
    pub fn opaque_payload(&self) -> Option<&[u8]> {
        self.opaque_payload.as_deref()
    }

    /// Returns this action with the opaque payload it carries in the opaque payload variant of
    /// the v7 Ironwood bundle.
    pub fn with_opaque_payload(mut self, opaque_payload: Vec<u8>) -> Self {
        self.opaque_payload = Some(opaque_payload);
        self
    }
}

impl Default for TransactionObject {
    fn default() -> Self {
        Self {
            hex: SerializedTransaction::from(
                [0u8; zakura_chain::transaction::MIN_TRANSPARENT_TX_SIZE as usize].to_vec(),
            ),
            height: Option::default(),
            confirmations: Option::default(),
            inputs: Vec::new(),
            outputs: Vec::new(),
            pq_inputs: Vec::new(),
            pq_outputs: Vec::new(),
            shielded_spends: Vec::new(),
            shielded_outputs: Vec::new(),
            joinsplits: Vec::new(),
            orchard: None,
            ironwood: None,
            value_pool_deltas: None,
            coinbase_bundle: None,
            binding_sig: None,
            joinsplit_pub_key: None,
            joinsplit_sig: None,
            value_balance: None,
            value_balance_zat: None,
            size: None,
            time: None,
            txid: transaction::Hash::from([0u8; 32]),
            in_active_chain: None,
            auth_digest: None,
            overwintered: false,
            version: 4,
            version_group_id: None,
            lock_time: 0,
            expiry_height: None,
            block_hash: None,
            block_time: None,
        }
    }
}

impl TransactionObject {
    /// Converts `tx` and `height` into a verbose
    /// [`GetRawTransactionResponse`](crate::methods::GetRawTransactionResponse).
    #[allow(clippy::too_many_arguments)]
    pub fn from_transaction(
        tx: impl AsRef<Transaction>,
        height: Option<block::Height>,
        confirmations: Option<i64>,
        network: &Network,
        block_time: Option<DateTime<Utc>>,
        block_hash: Option<block::Hash>,
        in_active_chain: Option<bool>,
        txid: transaction::Hash,
    ) -> Self {
        let tx = tx.as_ref();
        Self::from_serialized_transaction(
            tx,
            tx.into(),
            height,
            confirmations,
            network,
            block_time,
            block_hash,
            in_active_chain,
            txid,
        )
    }

    /// Converts `tx` like [`Self::from_transaction`], using `hex` as its Zcash
    /// consensus serialization instead of serializing it again.
    ///
    /// `hex` must be the serialization of `tx`.
    #[allow(clippy::unwrap_in_result)]
    #[allow(clippy::too_many_arguments)]
    pub fn from_serialized_transaction(
        tx: impl AsRef<Transaction>,
        hex: SerializedTransaction,
        height: Option<block::Height>,
        confirmations: Option<i64>,
        network: &Network,
        block_time: Option<DateTime<Utc>>,
        block_hash: Option<block::Hash>,
        in_active_chain: Option<bool>,
        txid: transaction::Hash,
    ) -> Self {
        let tx = tx.as_ref();
        let block_time = block_time.map(|bt| bt.timestamp());
        // `hex` already holds the serialized transaction, so its length is the size.
        let size = hex.as_ref().len().try_into().ok();
        Self {
            hex,
            height: if in_active_chain.unwrap_or_default() {
                height.map(|height| height.0 as i32)
            } else if block_hash.is_some() {
                // Side chain
                Some(-1)
            } else {
                // Mempool
                None
            },
            confirmations: if in_active_chain.unwrap_or_default() {
                confirmations
            } else if block_hash.is_some() {
                // Side chain
                Some(0)
            } else {
                // Mempool
                None
            },
            inputs: tx
                .inputs()
                .iter()
                .map(|input| match input {
                    zakura_chain::transparent::Input::Coinbase { sequence, .. } => {
                        Input::Coinbase {
                            coinbase: input
                                .coinbase_script()
                                .expect("we know it is a valid coinbase script"),
                            sequence: *sequence,
                        }
                    }
                    zakura_chain::transparent::Input::PrevOut {
                        sequence,
                        unlock_script,
                        outpoint,
                    } => Input::NonCoinbase {
                        txid: outpoint.hash.encode_hex(),
                        vout: outpoint.index,
                        script_sig: ScriptSig {
                            // https://github.com/zcash/zcash/blob/v6.11.0/src/rpc/rawtransaction.cpp#L240
                            asm: zcash_script::script::Code(unlock_script.as_raw_bytes().to_vec())
                                .to_asm(true),
                            hex: unlock_script.clone(),
                        },
                        sequence: *sequence,
                        value: None,
                        value_zat: None,
                        address: None,
                    },
                })
                .collect(),
            outputs: tx
                .outputs()
                .iter()
                .enumerate()
                .map(|output| {
                    // Parse the scriptPubKey to find destination addresses.
                    let (addresses, req_sigs) = output
                        .1
                        .address(network)
                        .map(|address| (vec![address.to_string()], 1))
                        .unzip();
                    // Copy the script bytes once for both `asm` and `type`.
                    let code =
                        zcash_script::script::Code(output.1.lock_script.as_raw_bytes().to_vec());

                    Output {
                        value: Zec::from(output.1.value).lossy_zec(),
                        value_zat: output.1.value.zatoshis(),
                        n: output.0 as u32,
                        script_pub_key: ScriptPubKey {
                            // https://github.com/zcash/zcash/blob/v6.11.0/src/rpc/rawtransaction.cpp#L271
                            // https://github.com/zcash/zcash/blob/v6.11.0/src/rpc/rawtransaction.cpp#L45
                            asm: code.to_asm(false),
                            hex: output.1.lock_script.clone(),
                            req_sigs,
                            r#type: code
                                .to_component()
                                .ok()
                                .and_then(|c| c.refine().ok())
                                .and_then(|component| zcash_script::solver::standard(&component))
                                .map(|kind| match kind {
                                    zcash_script::solver::ScriptKind::PubKeyHash { .. } => {
                                        "pubkeyhash"
                                    }
                                    zcash_script::solver::ScriptKind::ScriptHash { .. } => {
                                        "scripthash"
                                    }
                                    zcash_script::solver::ScriptKind::MultiSig { .. } => "multisig",
                                    zcash_script::solver::ScriptKind::NullData { .. } => "nulldata",
                                    zcash_script::solver::ScriptKind::PubKey { .. } => "pubkey",
                                })
                                .unwrap_or("nonstandard")
                                .to_string(),
                            addresses,
                        },
                    }
                })
                .collect(),
            pq_inputs: tx
                .pq_inputs()
                .iter()
                .map(|input| PqInput::from_input(input, tx.pq_sighash_variant()))
                .collect(),
            pq_outputs: tx
                .pq_outputs()
                .iter()
                .zip(tx.outputs().len()..)
                .map(|(output, n)| {
                    PqOutput::from_output(
                        output,
                        n.try_into()
                            .expect("a decoded transaction has fewer than 2^32 outputs"),
                    )
                })
                .collect(),
            shielded_spends: tx
                .sapling_spends_per_anchor()
                .map(|spend| {
                    let mut anchor = spend.per_spend_anchor.as_bytes();
                    anchor.reverse();

                    let mut nullifier = spend.nullifier.as_bytes();
                    nullifier.reverse();

                    let mut rk: [u8; 32] = spend.clone().rk.into();
                    rk.reverse();

                    let spend_auth_sig: [u8; 64] = spend.spend_auth_sig.into();

                    ShieldedSpend {
                        cv: spend.cv,
                        anchor,
                        nullifier,
                        rk,
                        proof: spend.zkproof.0,
                        spend_auth_sig,
                    }
                })
                .collect(),
            shielded_outputs: tx
                .sapling_outputs()
                .map(|output| {
                    let mut cm_u: [u8; 32] = output.cm_u.to_bytes();
                    cm_u.reverse();
                    let mut ephemeral_key: [u8; 32] = output.ephemeral_key.into();
                    ephemeral_key.reverse();
                    let enc_ciphertext: [u8; 580] = output.enc_ciphertext.into();
                    let out_ciphertext: [u8; 80] = output.out_ciphertext.into();

                    ShieldedOutput {
                        cv: output.cv,
                        cm_u,
                        ephemeral_key,
                        enc_ciphertext,
                        out_ciphertext,
                        proof: output.zkproof.0,
                    }
                })
                .collect(),
            joinsplits: tx
                .sprout_joinsplits()
                .map(|joinsplit| {
                    let mut ephemeral_key_bytes: [u8; 32] = joinsplit.ephemeral_key.to_bytes();
                    ephemeral_key_bytes.reverse();

                    JoinSplit {
                        old_public_value: Zec::from(joinsplit.vpub_old).lossy_zec(),
                        old_public_value_zat: joinsplit.vpub_old.zatoshis(),
                        new_public_value: Zec::from(joinsplit.vpub_new).lossy_zec(),
                        new_public_value_zat: joinsplit.vpub_new.zatoshis(),
                        anchor: joinsplit.anchor.bytes_in_display_order(),
                        nullifiers: joinsplit
                            .nullifiers
                            .iter()
                            .map(|n| n.bytes_in_display_order())
                            .collect(),
                        commitments: joinsplit
                            .commitments
                            .iter()
                            .map(|c| c.bytes_in_display_order())
                            .collect(),
                        one_time_pubkey: ephemeral_key_bytes,
                        random_seed: joinsplit.random_seed.bytes_in_display_order(),
                        macs: joinsplit
                            .vmacs
                            .iter()
                            .map(|m| m.bytes_in_display_order())
                            .collect(),
                        proof: joinsplit.zkproof.unwrap_or_default(),
                        ciphertexts: joinsplit
                            .enc_ciphertexts
                            .iter()
                            .map(|c| c.zcash_serialize_to_vec().unwrap_or_default())
                            .collect(),
                    }
                })
                .collect(),
            value_balance: Some(Zec::from(tx.sapling_value_balance().sapling_amount()).lossy_zec()),
            value_balance_zat: Some(tx.sapling_value_balance().sapling_amount().zatoshis()),
            orchard: Some(Orchard::from_orchard_shielded_data(
                tx.orchard_shielded_data(),
                tx.orchard_value_balance().orchard_amount(),
            )),
            ironwood: tx.ironwood_shielded_data().map(|ironwood_shielded_data| {
                Orchard::from_ironwood_shielded_data(
                    ironwood_shielded_data,
                    tx.ironwood_value_balance().ironwood_amount(),
                )
            }),
            value_pool_deltas: tx.value_pool_deltas().map(|deltas| {
                deltas
                    .into_iter()
                    .map(|(bundle, value)| ValuePoolDelta::from_delta(bundle, value))
                    .collect()
            }),
            coinbase_bundle: tx
                .v7_fields()
                .and_then(|fields| fields.coinbase.as_ref())
                .map(CoinbaseBundleObject::from_bundle),
            binding_sig: tx.sapling_binding_sig().map(|raw_sig| raw_sig.into()),
            joinsplit_pub_key: tx.joinsplit_pub_key().map(|raw_key| {
                // Display order is reversed in the RPC output.
                let mut key: [u8; 32] = raw_key.into();
                key.reverse();
                key
            }),
            joinsplit_sig: tx.joinsplit_sig().map(|raw_sig| raw_sig.into()),
            size,
            time: block_time,
            txid,
            in_active_chain,
            auth_digest: tx.auth_digest(),
            overwintered: tx.is_overwintered(),
            version: tx.version(),
            version_group_id: tx.version_group_id().map(|id| id.to_be_bytes().to_vec()),
            lock_time: tx.raw_lock_time(),
            // zcashd includes expiryheight only for Overwinter+ transactions.
            // For those, expiry_height of 0 means "no expiry" per ZIP-203.
            expiry_height: if tx.is_overwintered() {
                Some(tx.expiry_height().unwrap_or(Height(0)))
            } else {
                None
            },
            block_hash,
            block_time,
        }
    }
}

#[cfg(test)]
mod v7_tests;

#[cfg(test)]
mod tests {
    use proptest::{
        prelude::any,
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };
    use zakura_chain::{
        at_least_one,
        block::Height,
        ironwood::{self, tree},
        parameters::NetworkUpgrade,
        primitives::Halo2Proof,
        transaction::LockTime,
    };

    use super::*;

    #[test]
    fn orchard_flags_only_serialize_cross_address_when_set() {
        let orchard_flags = OrchardFlags::new(true, false);
        let orchard_flags_json =
            serde_json::to_value(orchard_flags).expect("Orchard flags should serialize to JSON");

        assert_eq!(orchard_flags_json["enableOutputs"], true);
        assert_eq!(orchard_flags_json["enableSpends"], false);
        assert!(
            orchard_flags_json.get("enableCrossAddress").is_none(),
            "Orchard flags should not include the Ironwood cross-address flag"
        );

        let ironwood_flags = OrchardFlags::new(false, true).with_cross_address(false);
        let ironwood_flags_json =
            serde_json::to_value(ironwood_flags).expect("Ironwood flags should serialize to JSON");

        assert_eq!(ironwood_flags_json["enableOutputs"], false);
        assert_eq!(ironwood_flags_json["enableSpends"], true);
        assert_eq!(ironwood_flags_json["enableCrossAddress"], false);
    }

    #[test]
    fn transaction_object_exposes_ironwood_actions_like_orchard() {
        let _init_guard = zakura_test::init();

        let mut runner = TestRunner::default();
        let action = any::<ironwood::Action>()
            .new_tree(&mut runner)
            .expect("test action strategy creates a value")
            .current();

        let value_balance: Amount = 123i64.try_into().expect("test amount is valid");
        let proof = Halo2Proof(vec![1; ::orchard::Proof::expected_proof_size(1)]);
        let ironwood_shielded_data = ironwood::ShieldedData::new(
            ironwood::Flags::ENABLE_SPENDS
                | ironwood::Flags::ENABLE_OUTPUTS
                | ironwood::Flags::ENABLE_CROSS_ADDRESS,
            value_balance,
            tree::Root::default(),
            proof.clone(),
            at_least_one![ironwood::AuthorizedAction {
                action,
                spend_auth_sig: [7u8; 64].into(),
            }],
            [9u8; 64].into(),
        );

        let tx = Arc::new(Transaction::V6 {
            network_upgrade: NetworkUpgrade::Nu6_3,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(1),
            inputs: Vec::new(),
            outputs: Vec::new(),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: Some(ironwood_shielded_data.clone()),
        });

        let transaction_object = TransactionObject::from_transaction(
            tx.clone(),
            None,
            None,
            &Network::Mainnet,
            None,
            None,
            None,
            tx.hash(),
        );

        let ironwood = transaction_object
            .ironwood
            .expect("Ironwood should be present in verbose RPC output");
        assert_eq!(ironwood.actions.len(), 1);
        assert_eq!(ironwood.value_balance_zat, value_balance.zatoshis());
        assert_eq!(ironwood.value_balance, Zec::from(value_balance).lossy_zec());
        let expected_flags = OrchardFlags::new(true, true).with_cross_address(true);
        assert_eq!(
            ironwood.flags.as_ref(),
            Some(&expected_flags),
            "Ironwood should include its cross-address flag"
        );
        assert_eq!(expected_flags.enable_cross_address(), Some(true));
        let flags_json = serde_json::to_value(ironwood.flags.as_ref().expect("Ironwood flags"))
            .expect("Ironwood flags should serialize to JSON");
        assert_eq!(flags_json["enableCrossAddress"], true);
        assert_eq!(
            ironwood.anchor,
            Some(
                ironwood_shielded_data
                    .shared_anchor
                    .bytes_in_display_order()
            )
        );
        assert_eq!(ironwood.proof, Some(proof.bytes_in_display_order()));
        assert_eq!(ironwood.binding_sig, Some([9u8; 64]));
        assert_eq!(ironwood.actions[0].spend_auth_sig, [7u8; 64]);
    }

    #[test]
    fn transaction_object_omits_absent_ironwood_actions() {
        let _init_guard = zakura_test::init();

        let tx = Arc::new(Transaction::V6 {
            network_upgrade: NetworkUpgrade::Nu6_3,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(1),
            inputs: Vec::new(),
            outputs: Vec::new(),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
        });

        let transaction_object = TransactionObject::from_transaction(
            tx.clone(),
            None,
            None,
            &Network::Mainnet,
            None,
            None,
            None,
            tx.hash(),
        );

        assert!(
            transaction_object.ironwood.is_none(),
            "Ironwood should be omitted when the transaction has no Ironwood actions"
        );

        let transaction_json = serde_json::to_value(transaction_object)
            .expect("verbose transaction object serializes to JSON");
        assert!(
            transaction_json.get("ironwood").is_none(),
            "serialized verbose transaction output should not contain an empty Ironwood object"
        );
    }

    #[test]
    fn transaction_object_size_is_the_serialized_length() {
        use zakura_chain::serialization::{ZcashDeserializeInto, ZcashSerialize};

        let _init_guard = zakura_test::init();

        for (height, bytes) in zakura_test::vectors::MAINNET_BLOCKS.iter() {
            let block: zakura_chain::block::Block = bytes
                .zcash_deserialize_into()
                .expect("block test vectors are structurally valid");
            for tx in &block.transactions {
                let transaction_object = TransactionObject::from_transaction(
                    tx.clone(),
                    None,
                    None,
                    &Network::Mainnet,
                    None,
                    None,
                    None,
                    tx.hash(),
                );

                assert_eq!(
                    transaction_object.size,
                    Some(
                        tx.zcash_serialized_size()
                            .try_into()
                            .expect("a transaction is at most 2 MB, so its size fits in i64")
                    ),
                    "size of a transaction in block {height}"
                );
            }
        }
    }
}

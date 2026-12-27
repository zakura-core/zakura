//! The parts of a v7 transaction that earlier transaction versions do not have.

#[cfg(any(test, feature = "proptest-impl"))]
use serde::Serialize;

use crate::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block,
    memory::{vec_capacity_bytes, AttributedMemorySize},
    transparent,
};

/// The maximum length of a coinbase bundle's `coinbaseData`.
pub const MAX_COINBASE_DATA_LEN: usize = 94;

// Block templates build v7 coinbases with zcash_primitives, which enforces its own copy of
// this limit, so a template must never accept data that the builder rejects.
const _: () =
    assert!(MAX_COINBASE_DATA_LEN == zcash_primitives::transaction::v7::MAX_COINBASE_DATA_LEN);

/// The `mValuePoolDeltas` entries of a v7 transaction other than the Sapling, Orchard,
/// and Ironwood balancing values.
///
/// The shielded bundles carry their balancing values as their own value balances, so
/// they are not repeated here. A zero delta is an absent entry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub struct ValueDeltas {
    /// The transparent bundle's delta: the value of the spent outputs minus the value of
    /// the created outputs, counting legacy and post-quantum (PQ) ones alike.
    pub transparent: Amount<NegativeAllowed>,
    /// The coinbase bundle's delta: the block subsidy less the lockbox deposits and the
    /// ZIP 235 fee contribution.
    pub coinbase: Amount<NegativeAllowed>,
    /// The fee bundle's delta (ZIP 2002): the negated fee of a non-coinbase transaction,
    /// or the fees that a coinbase transaction collects.
    pub fee: Amount<NegativeAllowed>,
    /// The ZIP 233 NSM bundle's delta.
    pub nsm: Amount<NegativeAllowed>,
}

/// The parts of a v7 transaction that earlier transaction versions do not have.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub struct V7Fields {
    /// An experimental recovery envelope, mutually exclusive with ordinary bundles.
    #[cfg_attr(any(test, feature = "proptest-impl"), serde(skip))]
    pub recovery: Option<Box<super::Recovery>>,
    /// The value pool deltas that no bundle carries as its value balance.
    pub value_deltas: ValueDeltas,
    /// The coinbase bundle, present exactly in a coinbase transaction.
    pub coinbase: Option<CoinbaseBundle>,
    /// The post-quantum (PQ) inputs of the transparent bundle, in encoding order. They
    /// follow the legacy inputs and outputs in the bundle's effecting data, and their
    /// scripts follow the legacy scripts in its authorizing data.
    pub pq_inputs: Vec<transparent::PqInput>,
    /// How the PQ inputs are authorized: every PQ input's `sighashInfo` selects this
    /// variant. [`transparent::PqSighashVariant::Individual`] when there are no PQ inputs.
    #[cfg_attr(
        any(test, feature = "proptest-impl"),
        serde(serialize_with = "serialize_variant_byte")
    )]
    pub pq_sighash_variant: transparent::PqSighashVariant,
    /// The post-quantum (PQ) outputs of the transparent bundle, in encoding order.
    ///
    /// PQ coins share the transparent UTXO set: PQ output `j` of a transaction with `n`
    /// legacy transparent outputs has the output index `n + j`.
    pub pq_outputs: Vec<transparent::PqOutput>,
}

/// Serializes a PQ sighash variant as its `sighashVariant` byte, for test snapshots.
#[cfg(any(test, feature = "proptest-impl"))]
fn serialize_variant_byte<S: serde::Serializer>(
    variant: &transparent::PqSighashVariant,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_u8(variant.variant_byte())
}

impl V7Fields {
    /// Returns `true` if the transaction has a PQ input or output.
    pub fn has_pq(&self) -> bool {
        !(self.pq_inputs.is_empty() && self.pq_outputs.is_empty())
    }
}

impl AttributedMemorySize for V7Fields {
    fn attributed_memory_size_bytes(&self) -> u64 {
        let coinbase = self.coinbase.as_ref().map_or(0, |coinbase| {
            vec_capacity_bytes(&coinbase.lockbox_deposits)
                .saturating_add(vec_capacity_bytes(&coinbase.coinbase_data))
                .saturating_add(
                    coinbase
                        .miner_poll
                        .as_ref()
                        .map_or(0, |poll| vec_capacity_bytes(&poll.signals)),
                )
        });
        let pq_inputs = self
            .pq_inputs
            .iter()
            .fold(vec_capacity_bytes(&self.pq_inputs), |total, input| {
                total.saturating_add(input.unlock_script.attributed_memory_size_bytes())
            });
        coinbase
            .saturating_add(self.recovery.as_ref().map_or(0, |r| r.memory_size() as u64))
            .saturating_add(pq_inputs)
            .saturating_add(vec_capacity_bytes(&self.pq_outputs))
    }
}

/// A miner's signal on one subject of a poll.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub struct MinerSignal {
    /// The subject of the signal.
    pub signal_code: u8,
    /// The miner's level of support for the subject.
    pub level_of_support: u8,
}

/// The signals a miner gives in response to one poll.
///
/// Consensus assigns no meaning to the signals beyond their encoding rules.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub struct MinerPoll {
    signals: Vec<MinerSignal>,
    poll_digest: [u8; 16],
}

impl MinerPoll {
    /// Constructs a poll response from signals in strictly ascending order of
    /// `signal_code`, which implies there are at most 256.
    pub fn new(signals: Vec<MinerSignal>, poll_digest: [u8; 16]) -> Result<Self, CoinbaseError> {
        if signals.is_empty() {
            return Err(CoinbaseError::EmptyMinerPoll);
        }
        if signals
            .windows(2)
            .any(|pair| pair[1].signal_code <= pair[0].signal_code)
        {
            return Err(CoinbaseError::UnorderedMinerSignals);
        }
        Ok(Self {
            signals,
            poll_digest,
        })
    }

    /// Returns the signals, in ascending order of `signal_code`.
    pub fn signals(&self) -> &[MinerSignal] {
        &self.signals
    }

    /// Returns the digest identifying the poll that the signals respond to.
    pub fn poll_digest(&self) -> &[u8; 16] {
        &self.poll_digest
    }
}

/// An identifier from ZIP 248's Lockbox Identifier Registry.
///
/// Decoding accepts any identifier up to `MAX_COMPACT_SIZE`, as `zcash_primitives` does,
/// so a parser needs no change when a lockbox is added.
/// Block validation accepts only the deposits that the block's funding streams make.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub struct LockboxId(u32);

impl LockboxId {
    /// The deferred development fund lockbox (`DEFERRED_POOL`, ZIP 2001).
    pub const DEFERRED_POOL: Self = Self(0);

    /// The Future Dev and Legal Defense Fund lockbox (`FDLDF_POOL`, ZIP 1018).
    pub const FDLDF_POOL: Self = Self(1);

    /// Returns the identifier for `id`, the value of a `lockboxId` field.
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    /// Returns the value of the identifier's `lockboxId` field.
    pub const fn id(self) -> u32 {
        self.0
    }
}

/// One entry of a coinbase bundle's `mLockboxDeposits`: the part of the block subsidy
/// that the block deposits into one lockbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub struct LockboxDeposit {
    /// The lockbox that receives the deposit.
    pub lockbox_id: LockboxId,
    /// The deposited value, which a coinbase bundle never holds as zero.
    pub value: Amount<NonNegative>,
}

/// A violation of the coinbase bundle's encoding rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoinbaseError {
    /// `blockHeight` is zero or above [`block::Height::MAX`].
    BlockHeightOutOfRange,
    /// The lockbox deposits are not in strictly ascending order of `lockboxId`.
    UnorderedLockboxDeposits,
    /// A lockbox deposit is zero. A zero deposit is encoded by omitting its entry.
    ZeroLockboxDeposit,
    /// The lockbox deposits total more than `blockSubsidy`.
    LockboxExceedsSubsidy,
    /// `coinbaseData` is longer than [`MAX_COINBASE_DATA_LEN`] bytes.
    CoinbaseDataTooLong,
    /// The signals are not in strictly ascending order of `signal_code`.
    UnorderedMinerSignals,
    /// A poll response has no signals; it is encoded by omitting the poll instead.
    EmptyMinerPoll,
}

impl CoinbaseError {
    /// Describes the violated rule, for errors that carry static messages.
    pub fn message(self) -> &'static str {
        match self {
            Self::BlockHeightOutOfRange => "coinbase blockHeight is out of range",
            Self::UnorderedLockboxDeposits => {
                "coinbase lockbox deposits are not in strictly ascending order"
            }
            Self::ZeroLockboxDeposit => "a coinbase lockbox deposit is zero",
            Self::LockboxExceedsSubsidy => "coinbase lockbox deposits exceed its blockSubsidy",
            Self::CoinbaseDataTooLong => "coinbaseData is longer than 94 bytes",
            Self::UnorderedMinerSignals => "miner signals are not in strictly ascending order",
            Self::EmptyMinerPoll => "a miner poll response needs at least one signal",
        }
    }
}

impl std::fmt::Display for CoinbaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for CoinbaseError {}

/// The coinbase bundle of a v7 coinbase transaction ([ZIP 248]).
///
/// It replaces the coinbase input of earlier transaction versions: its presence makes a
/// v7 transaction a coinbase transaction, and it states the block height. It has no
/// authorizing data.
///
/// [ZIP 248]: https://zips.z.cash/zip-0248
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub struct CoinbaseBundle {
    height: block::Height,
    block_subsidy: Amount<NonNegative>,
    lockbox_deposits: Vec<LockboxDeposit>,
    coinbase_data: Vec<u8>,
    miner_poll: Option<MinerPoll>,
}

impl CoinbaseBundle {
    /// Constructs a coinbase bundle, checking the ZIP 248 rules on its own fields.
    ///
    /// Whether the fields match the block that contains the transaction is checked by
    /// consensus, not here.
    pub fn new(
        height: block::Height,
        block_subsidy: Amount<NonNegative>,
        lockbox_deposits: Vec<LockboxDeposit>,
        coinbase_data: Vec<u8>,
        miner_poll: Option<MinerPoll>,
    ) -> Result<Self, CoinbaseError> {
        // ZIP 248 allows any nonzero `u32`, but consensus requires the block's own height,
        // which is at most `Height::MAX`. Rejecting more here, as the legacy coinbase
        // parser does, keeps that invariant and rejects no valid block.
        if height.0 == 0 || height > block::Height::MAX {
            return Err(CoinbaseError::BlockHeightOutOfRange);
        }
        if lockbox_deposits
            .windows(2)
            .any(|pair| pair[1].lockbox_id <= pair[0].lockbox_id)
        {
            return Err(CoinbaseError::UnorderedLockboxDeposits);
        }
        if lockbox_deposits
            .iter()
            .any(|deposit| deposit.value.is_zero())
        {
            return Err(CoinbaseError::ZeroLockboxDeposit);
        }
        let total: Result<Amount<NonNegative>, _> =
            lockbox_deposits.iter().map(|deposit| deposit.value).sum();
        if !total.is_ok_and(|total| total <= block_subsidy) {
            return Err(CoinbaseError::LockboxExceedsSubsidy);
        }
        if coinbase_data.len() > MAX_COINBASE_DATA_LEN {
            return Err(CoinbaseError::CoinbaseDataTooLong);
        }
        Ok(Self {
            height,
            block_subsidy,
            lockbox_deposits,
            coinbase_data,
            miner_poll,
        })
    }

    /// Returns the height of the block that the transaction is mined in.
    pub fn height(&self) -> block::Height {
        self.height
    }

    /// Returns the block subsidy for that block.
    pub fn block_subsidy(&self) -> Amount<NonNegative> {
        self.block_subsidy
    }

    /// Returns the deposits into each lockbox, in ascending order of `lockboxId`.
    pub fn lockbox_deposits(&self) -> &[LockboxDeposit] {
        &self.lockbox_deposits
    }

    /// Returns the data chosen by the miner.
    pub fn coinbase_data(&self) -> &[u8] {
        &self.coinbase_data
    }

    /// Returns the miner's response to a poll, if any.
    pub fn miner_poll(&self) -> Option<&MinerPoll> {
        self.miner_poll.as_ref()
    }
}

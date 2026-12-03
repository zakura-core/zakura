//! Network upgrade consensus parameters for Zcash.

use NetworkUpgrade::*;

use crate::block;
use crate::parameters::{Network, Network::*};
use crate::serialization::BytesInDisplayOrder;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::LazyLock;

use chrono::{DateTime, Duration, Utc};
use hex::{FromHex, ToHex};

#[cfg(any(test, feature = "proptest-impl"))]
use proptest_derive::Arbitrary;

/// A Zcash network upgrade.
///
/// Network upgrades change the Zcash network protocol or consensus rules. Note that they have no
/// designated codenames from NU5 onwards.
///
/// Enum variants must be ordered by activation height, and listed in the same order in
/// [`NETWORK_UPGRADES`].
#[derive(Copy, Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Ord, PartialOrd)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Arbitrary))]
pub enum NetworkUpgrade {
    /// The Zcash protocol for a Genesis block.
    ///
    /// Zcash genesis blocks use a different set of consensus rules from
    /// other BeforeOverwinter blocks, so we treat them like a separate network
    /// upgrade.
    Genesis,
    /// The Zcash protocol before the Overwinter upgrade.
    ///
    /// We avoid using `Sprout`, because the specification says that Sprout
    /// is the name of the pre-Sapling protocol, before and after Overwinter.
    BeforeOverwinter,
    /// The Zcash protocol after the Overwinter upgrade.
    Overwinter,
    /// The Zcash protocol after the Sapling upgrade.
    Sapling,
    /// The Zcash protocol after the Blossom upgrade.
    Blossom,
    /// The Zcash protocol after the Heartwood upgrade.
    Heartwood,
    /// The Zcash protocol after the Canopy upgrade.
    Canopy,
    /// The Zcash protocol after the NU5 upgrade.
    #[serde(rename = "NU5")]
    Nu5,
    /// The Zcash protocol after the NU6 upgrade.
    #[serde(rename = "NU6")]
    Nu6,
    /// The Zcash protocol after the NU6.1 upgrade.
    #[serde(rename = "NU6.1")]
    Nu6_1,
    /// The Zcash protocol after the NU6.2 upgrade.
    #[serde(rename = "NU6.2")]
    Nu6_2,
    /// The Zcash protocol after the NU6.3 upgrade.
    #[serde(rename = "NU6.3")]
    Nu6_3,
    /// The Zcash protocol after the NU7 upgrade.
    #[serde(rename = "NU7")]
    Nu7,
    /// The Zcash protocol after the NU7.1 upgrade.
    ///
    /// Its rules are being prepared ahead of the NU7.1 coinholder poll and will
    /// change to match the result. It has no Mainnet or Testnet activation height.
    #[serde(rename = "NU7.1")]
    Nu7_1,

    #[cfg(zcash_unstable = "zfuture")]
    ZFuture,
}

/// Every [`NetworkUpgrade`], in activation order.
const NETWORK_UPGRADES: &[NetworkUpgrade] = &[
    Genesis,
    BeforeOverwinter,
    Overwinter,
    Sapling,
    Blossom,
    Heartwood,
    Canopy,
    Nu5,
    Nu6,
    Nu6_1,
    Nu6_2,
    Nu6_3,
    Nu7,
    Nu7_1,
    #[cfg(zcash_unstable = "zfuture")]
    ZFuture,
];

// Each variant's discriminant is its declaration position, so this rejects a list with
// missing, repeated, or reordered variants before the last one.
const _: () = {
    let mut position = 0;
    while position < NETWORK_UPGRADES.len() {
        // `NetworkUpgrade` is a fieldless enum with fewer than 256 variants.
        assert!(NETWORK_UPGRADES[position] as usize == position);
        position += 1;
    }
};

impl TryFrom<u32> for NetworkUpgrade {
    type Error = crate::Error;

    fn try_from(branch_id: u32) -> Result<Self, Self::Error> {
        CONSENSUS_BRANCH_IDS
            .iter()
            .find(|id| id.1 == ConsensusBranchId(branch_id))
            .map(|nu| nu.0)
            .ok_or(Self::Error::InvalidConsensusBranchId)
    }
}

impl fmt::Display for NetworkUpgrade {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        // Same as the debug representation for now
        fmt::Debug::fmt(self, f)
    }
}

/// Mainnet network upgrade activation heights.
///
/// This is actually a bijective map, but it is const, so we use a vector, and
/// do the uniqueness check in the unit tests.
///
/// # Correctness
///
/// Don't use this directly; use NetworkUpgrade::activation_list() so that
/// we can switch to fake activation heights for some tests.
pub(super) const MAINNET_ACTIVATION_HEIGHTS: &[(block::Height, NetworkUpgrade)] = {
    use super::constants::activation_heights::mainnet::*;
    &[
        (block::Height(0), Genesis),
        (BEFORE_OVERWINTER, BeforeOverwinter),
        (OVERWINTER, Overwinter),
        (SAPLING, Sapling),
        (BLOSSOM, Blossom),
        (HEARTWOOD, Heartwood),
        (CANOPY, Canopy),
        (NU5, Nu5),
        (NU6, Nu6),
        (NU6_1, Nu6_1),
        (NU6_2, Nu6_2),
        (NU6_3, Nu6_3),
        (NU7, Nu7),
    ]
};
/// Testnet network upgrade activation heights.
///
/// This is actually a bijective map, but it is const, so we use a vector, and
/// do the uniqueness check in the unit tests.
///
/// # Correctness
///
/// Don't use this directly; use NetworkUpgrade::activation_list() so that
/// we can switch to fake activation heights for some tests.
pub(super) const TESTNET_ACTIVATION_HEIGHTS: &[(block::Height, NetworkUpgrade)] = {
    use super::constants::activation_heights::testnet::*;
    &[
        (block::Height(0), Genesis),
        (BEFORE_OVERWINTER, BeforeOverwinter),
        (OVERWINTER, Overwinter),
        (SAPLING, Sapling),
        (BLOSSOM, Blossom),
        (HEARTWOOD, Heartwood),
        (CANOPY, Canopy),
        (NU5, Nu5),
        (NU6, Nu6),
        (NU6_1, Nu6_1),
        (NU6_2, Nu6_2),
        (NU6_3, Nu6_3),
        (NU7, Nu7),
    ]
};

/// The Consensus Branch Id, used to bind transactions and blocks to a
/// particular network upgrade.
#[derive(Copy, Clone, Debug, Default, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct ConsensusBranchId(pub(crate) u32);

impl BytesInDisplayOrder<false, 4> for ConsensusBranchId {
    fn bytes_in_serialized_order(&self) -> [u8; 4] {
        self.0.to_be_bytes()
    }

    fn from_bytes_in_serialized_order(bytes: [u8; 4]) -> Self {
        ConsensusBranchId(u32::from_be_bytes(bytes))
    }
}

impl From<ConsensusBranchId> for u32 {
    fn from(branch: ConsensusBranchId) -> u32 {
        branch.0
    }
}

impl From<u32> for ConsensusBranchId {
    fn from(branch: u32) -> Self {
        ConsensusBranchId(branch)
    }
}

impl ToHex for &ConsensusBranchId {
    fn encode_hex<T: FromIterator<char>>(&self) -> T {
        self.bytes_in_display_order().encode_hex()
    }

    fn encode_hex_upper<T: FromIterator<char>>(&self) -> T {
        self.bytes_in_display_order().encode_hex_upper()
    }
}

impl ToHex for ConsensusBranchId {
    fn encode_hex<T: FromIterator<char>>(&self) -> T {
        self.bytes_in_display_order().encode_hex()
    }

    fn encode_hex_upper<T: FromIterator<char>>(&self) -> T {
        self.bytes_in_display_order().encode_hex_upper()
    }
}

impl FromHex for ConsensusBranchId {
    type Error = <[u8; 4] as FromHex>::Error;

    fn from_hex<T: AsRef<[u8]>>(hex: T) -> Result<Self, Self::Error> {
        let branch = <[u8; 4]>::from_hex(hex)?;
        Ok(ConsensusBranchId(u32::from_be_bytes(branch)))
    }
}

impl fmt::Display for ConsensusBranchId {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&self.encode_hex::<String>())
    }
}

impl TryFrom<ConsensusBranchId> for zcash_protocol::consensus::BranchId {
    type Error = crate::Error;

    fn try_from(id: ConsensusBranchId) -> Result<Self, Self::Error> {
        zcash_protocol::consensus::BranchId::try_from(u32::from(id))
            .map_err(|_| Self::Error::InvalidConsensusBranchId)
    }
}

/// Network Upgrade Consensus Branch Ids.
///
/// Branch ids are the same for mainnet and testnet. If there is a testnet
/// rollback after a bug, the branch id changes.
///
/// Branch ids were introduced in the Overwinter upgrade, so there are no
/// Genesis or BeforeOverwinter branch ids.
///
/// This is actually a bijective map, but it is const, so we use a vector, and
/// do the uniqueness check in the unit tests.
pub(crate) const CONSENSUS_BRANCH_IDS: &[(NetworkUpgrade, ConsensusBranchId)] = &[
    (Overwinter, ConsensusBranchId(0x5ba81b19)),
    (Sapling, ConsensusBranchId(0x76b809bb)),
    (Blossom, ConsensusBranchId(0x2bb40e60)),
    (Heartwood, ConsensusBranchId(0xf5b9230b)),
    (Canopy, ConsensusBranchId(0xe9ff75a6)),
    (Nu5, ConsensusBranchId(0xc2d6d0b4)),
    (Nu6, ConsensusBranchId(0xc8e71055)),
    (Nu6_1, ConsensusBranchId(0x4dec4df0)),
    (Nu6_2, ConsensusBranchId(0x5437f330)),
    (Nu6_3, ConsensusBranchId(0x37a5165b)),
    // The NU7 consensus branch ID from ZIP 259, matching zcash_protocol's `BranchId::Nu7`.
    (Nu7, ConsensusBranchId(0x77190ad9)),
    // Placeholder until the NU7.1 deployment ZIP assigns a branch ID. Test builds only, so
    // release builds reject NU7.1 blocks on networks that configure it.
    #[cfg(any(test, feature = "zakura-test"))]
    (Nu7_1, ConsensusBranchId(0xfffffffe)),
    #[cfg(zcash_unstable = "zfuture")]
    (ZFuture, ConsensusBranchId(0xfffffffd)),
];

/// Whether this build knows a consensus branch ID for NU7.1, and so can validate NU7.1
/// blocks.
///
/// Only test builds do, through the placeholder in [`CONSENSUS_BRANCH_IDS`]. This reads that
/// table, so it always agrees with the branch IDs the build accepts.
pub const NU7_1_HAS_BRANCH_ID: bool = {
    let mut index = 0;
    let mut found = false;
    while index < CONSENSUS_BRANCH_IDS.len() {
        found |= matches!(CONSENSUS_BRANCH_IDS[index].0, Nu7_1);
        index += 1;
    }
    found
};

/// Mainnet activation heights as a map, built once instead of on every lookup.
static MAINNET_ACTIVATION_MAP: LazyLock<BTreeMap<block::Height, NetworkUpgrade>> =
    LazyLock::new(|| MAINNET_ACTIVATION_HEIGHTS.iter().cloned().collect());

/// The target block spacing before Blossom.
const PRE_BLOSSOM_POW_TARGET_SPACING: i64 = 150;

/// The target block spacing after Blossom activation.
pub const POST_BLOSSOM_POW_TARGET_SPACING: u32 = 75;

/// The target block spacing after NU7 activation, in seconds.
///
/// `PostNU7PoWTargetSpacing` in ZIP 218.
pub const POST_NU7_POW_TARGET_SPACING: u32 = 25;

/// The target block spacing after NU7.1 activation, in seconds.
///
/// `TwentySecondPoWTargetSpacing` in ZIP 223.
pub const POST_NU7_1_POW_TARGET_SPACING: u32 = 20;

/// The ratio between the post-Blossom and post-NU7 block target spacings.
///
/// `NU7PoWTargetSpacingRatio` in ZIP 218:
/// `PostBlossomPoWTargetSpacing / PostNU7PoWTargetSpacing = 75 / 25 = 3`.
pub const NU7_POW_TARGET_SPACING_RATIO: u32 =
    POST_BLOSSOM_POW_TARGET_SPACING / POST_NU7_POW_TARGET_SPACING;

/// The averaging window for difficulty threshold arithmetic mean calculations.
///
/// `PoWAveragingWindow` in the Zcash specification. ZIP 218 makes this window
/// height-dependent, so prefer [`NetworkUpgrade::averaging_window`] or
/// [`NetworkUpgrade::averaging_window_for_height`] over this constant.
pub const POW_AVERAGING_WINDOW: usize = PRE_NU7_POW_AVERAGING_WINDOW;

/// The averaging window for difficulty threshold arithmetic mean calculations
/// before NU7.
///
/// `PoWAveragingWindow` in the Zcash specification.
pub const PRE_NU7_POW_AVERAGING_WINDOW: usize = 17;

/// The averaging window for difficulty threshold arithmetic mean calculations
/// from NU7 onwards.
///
/// `PostNU7PoWAveragingWindow` in ZIP 218. The window covers the same wall-clock
/// timespan at 25 second spacing that 17 blocks covered at the launch 150 second
/// spacing: `17 * (150 / 25) = 102` blocks.
pub const POST_NU7_POW_AVERAGING_WINDOW: usize = 102;

/// The averaging window for difficulty threshold arithmetic mean calculations
/// from NU7.1 onwards.
///
/// `TwentySecondPoWAveragingWindow` in ZIP 223. 128 blocks at 20 seconds span
/// 2,560 seconds, close to the 2,550 seconds ZIP 218's window spans at 25 seconds.
pub const POST_NU7_1_POW_AVERAGING_WINDOW: usize = 128;

/// The largest consensus averaging window, which bounds the number of relevant
/// blocks a difficulty adjustment can read.
///
/// Every build retains enough validation context for this window. The active
/// window remains height-dependent; see [`NetworkUpgrade::averaging_window`].
pub const MAX_POW_AVERAGING_WINDOW: usize = POST_NU7_1_POW_AVERAGING_WINDOW;

/// Per-block limit on the total number of actions in each Orchard-protocol
/// pool, applied from NU7 until NU7.1.
///
/// `OrchardProtocolBlockActionLimit` in ZIP 218. It applies separately to
/// Orchard actions and to Ironwood actions. Both pools share the single
/// [`GLOBAL_SHIELDED_BUDGET`], so a block cannot spend the per-pool limit
/// twice.
pub const ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT: u32 = 330;

/// Per-block limit on the total number of Sapling spends plus outputs, applied
/// from NU7 until NU7.1.
///
/// `SaplingBlockIOLimit` in ZIP 218.
pub const SAPLING_BLOCK_IO_LIMIT: u32 = 300;

/// Per-block limit on the total number of Sprout JoinSplits, applied from NU7
/// activation onwards.
///
/// `SproutBlockJoinSplitLimit` in ZIP 218, which sets it to zero. ZIP 2003
/// disallows version 4 transactions from NU7 activation, and only version 2, 3,
/// and 4 transactions can contain JoinSplits. So no block at or after NU7 can
/// contain a JoinSplit.
pub const SPROUT_BLOCK_JOINSPLIT_LIMIT: u32 = 0;

/// Per-block budget for the total shielded cost across all pools, applied from
/// NU7 until NU7.1.
///
/// `GlobalShieldedBudget` in ZIP 218. It bounds the worst-case shielded sync
/// bandwidth per block whichever combination of pools a block uses. Orchard and
/// Ironwood actions draw on this one budget, so they do not get a separate 330
/// units each. Sprout JoinSplits count twice because each produces two shielded
/// outputs.
pub const GLOBAL_SHIELDED_BUDGET: u32 = 330;

/// Per-block limit on the total number of actions in each Orchard-protocol
/// pool from NU7.1.
///
/// `TwentySecondOrchardProtocolBlockActionLimit` in ZIP 223: 4/5 of
/// [`ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT`], so the daily maximum stays the same
/// at 20 second spacing.
pub const POST_NU7_1_ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT: u32 = 264;

/// Per-block limit on the total number of Sapling spends plus outputs from NU7.1.
///
/// `TwentySecondSaplingBlockIOLimit` in ZIP 223: 4/5 of [`SAPLING_BLOCK_IO_LIMIT`].
pub const POST_NU7_1_SAPLING_BLOCK_IO_LIMIT: u32 = 240;

/// Per-block budget for the total shielded cost across all pools from NU7.1.
///
/// `TwentySecondGlobalShieldedBudget` in ZIP 223: 4/5 of [`GLOBAL_SHIELDED_BUDGET`].
pub const POST_NU7_1_GLOBAL_SHIELDED_BUDGET: u32 = 264;

/// The per-block shielded limits that ZIP 218 and ZIP 223 set at a height.
///
/// See [`NetworkUpgrade::shielded_block_limits`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ShieldedBlockLimits {
    /// The limit on Orchard actions, and separately on Ironwood actions.
    pub orchard_protocol_actions: u32,
    /// The limit on Sapling spends plus outputs.
    pub sapling_ios: u32,
    /// The limit on Sprout JoinSplits.
    pub sprout_joinsplits: u32,
    /// The budget for the total shielded cost across all pools.
    pub global_shielded_budget: u32,
}

/// The multiplier used to derive the Testnet minimum difficulty time gap before
/// NU7.
///
/// Based on <https://zips.z.cash/zip-0208#minimum-difficulty-blocks-on-the-test-network>
const PRE_NU7_TESTNET_MINIMUM_DIFFICULTY_GAP_MULTIPLIER: i32 = 6;

/// The multiplier used to derive the Testnet minimum difficulty time gap from
/// NU7 onwards. It preserves the pre-NU7 gap of 450 seconds at NU7, and gives
/// ZIP 223's 360 seconds at NU7.1.
const POST_NU7_TESTNET_MINIMUM_DIFFICULTY_GAP_MULTIPLIER: i32 = 18;

/// The start height for the testnet minimum difficulty consensus rule.
///
/// Based on <https://zips.z.cash/zip-0208#minimum-difficulty-blocks-on-the-test-network>
const TESTNET_MINIMUM_DIFFICULTY_START_HEIGHT: block::Height = block::Height(299_188);

/// The activation height for the block maximum time rule on Testnet.
///
/// Part of the block header consensus rules in the Zcash specification at
/// <https://zips.z.cash/protocol/protocol.pdf#blockheader>
pub const TESTNET_MAX_TIME_START_HEIGHT: block::Height = block::Height(653_606);

impl Network {
    /// Returns a map between activation heights and network upgrades for `network`,
    /// in ascending height order.
    ///
    /// If the activation height of a future upgrade is not known, that
    /// network upgrade does not appear in the list.
    ///
    /// This is actually a bijective map.
    ///
    /// Note: This skips implicit network upgrade activations, use [`Network::full_activation_list`]
    ///       to get an explicit list of all network upgrade activations.
    pub fn activation_list(&self) -> BTreeMap<block::Height, NetworkUpgrade> {
        self.activation_map().clone()
    }

    /// Returns the map behind [`Network::activation_list`] without copying it.
    fn activation_map(&self) -> &BTreeMap<block::Height, NetworkUpgrade> {
        match self {
            Mainnet => &MAINNET_ACTIVATION_MAP,
            Testnet(params) => params.activation_heights(),
        }
    }

    /// Returns a vector of all implicit and explicit network upgrades for `network`,
    /// in ascending height order.
    pub fn full_activation_list(&self) -> Vec<(block::Height, NetworkUpgrade)> {
        NetworkUpgrade::iter()
            .filter_map(|nu| Some((NetworkUpgrade::activation_height(&nu, self)?, nu)))
            .collect()
    }
}

impl NetworkUpgrade {
    /// Returns the current network upgrade and its activation height for `network` and `height`.
    pub fn current_with_activation_height(
        network: &Network,
        height: block::Height,
    ) -> (NetworkUpgrade, block::Height) {
        network
            .activation_map()
            .range(..=height)
            .map(|(&h, &nu)| (nu, h))
            .next_back()
            .expect("every height has a current network upgrade")
    }

    /// Returns the current network upgrade for `network` and `height`.
    pub fn current(network: &Network, height: block::Height) -> NetworkUpgrade {
        network
            .activation_map()
            .range(..=height)
            .map(|(_, nu)| *nu)
            .next_back()
            .expect("every height has a current network upgrade")
    }

    /// Returns the next expected network upgrade after this network upgrade.
    pub fn next_upgrade(self) -> Option<Self> {
        Self::iter().skip_while(|&nu| self != nu).nth(1)
    }

    /// Returns the next network upgrade for `network` and `height`.
    ///
    /// Returns None if the next upgrade has not been implemented in Zebra
    /// yet.
    #[cfg(test)]
    pub fn next(network: &Network, height: block::Height) -> Option<NetworkUpgrade> {
        use std::ops::Bound::*;

        network
            .activation_map()
            .range((Excluded(height), Unbounded))
            .map(|(_, nu)| *nu)
            .next()
    }

    /// Returns the activation height for this network upgrade on `network`, or
    ///
    /// Returns the activation height of the first network upgrade that follows
    /// this network upgrade if there is no activation height for this network upgrade
    /// such as on Regtest or a configured Testnet where multiple network upgrades have the
    /// same activation height, or if one is omitted when others that follow it are included.
    ///
    /// Returns None if this network upgrade is a future upgrade, and its
    /// activation height has not been set yet.
    ///
    /// Returns None if this network upgrade has not been configured on a Testnet or Regtest.
    pub fn activation_height(&self, network: &Network) -> Option<block::Height> {
        network
            .activation_map()
            .iter()
            .find(|(_, nu)| nu == &self)
            .map(|(height, _)| *height)
            .or_else(|| {
                self.next_upgrade()
                    .and_then(|next_nu| next_nu.activation_height(network))
            })
    }

    /// Returns `true` if `height` is the activation height of any network upgrade
    /// on `network`.
    ///
    /// Use [`NetworkUpgrade::activation_height`] to get the specific network
    /// upgrade.
    pub fn is_activation_height(network: &Network, height: block::Height) -> bool {
        network.activation_map().contains_key(&height)
    }

    /// Returns an unordered mapping between NetworkUpgrades and their ConsensusBranchIds.
    ///
    /// Branch ids are the same for mainnet and testnet.
    ///
    /// If network upgrade does not have a branch id, that network upgrade does
    /// not appear in the list.
    ///
    /// This is actually a bijective map.
    #[cfg(test)]
    pub(crate) fn branch_id_list() -> std::collections::HashMap<NetworkUpgrade, ConsensusBranchId> {
        CONSENSUS_BRANCH_IDS.iter().cloned().collect()
    }

    /// Returns the consensus branch id for this network upgrade.
    ///
    /// Returns None if this network upgrade has no consensus branch id.
    pub fn branch_id(&self) -> Option<ConsensusBranchId> {
        CONSENSUS_BRANCH_IDS
            .iter()
            .find(|(network_upgrade, _)| network_upgrade == self)
            .map(|&(_, branch_id)| branch_id)
    }

    /// Returns the target block spacing for the network upgrade.
    ///
    /// Based on [`PRE_BLOSSOM_POW_TARGET_SPACING`] and
    /// [`POST_BLOSSOM_POW_TARGET_SPACING`] from the Zcash specification.
    pub fn target_spacing(&self) -> Duration {
        let spacing_seconds = match self {
            Genesis | BeforeOverwinter | Overwinter | Sapling => PRE_BLOSSOM_POW_TARGET_SPACING,
            Blossom | Heartwood | Canopy | Nu5 | Nu6 | Nu6_1 | Nu6_2 | Nu6_3 => {
                POST_BLOSSOM_POW_TARGET_SPACING.into()
            }
            Nu7 => POST_NU7_POW_TARGET_SPACING.into(),
            Nu7_1 => POST_NU7_1_POW_TARGET_SPACING.into(),

            #[cfg(zcash_unstable = "zfuture")]
            ZFuture => POST_NU7_1_POW_TARGET_SPACING.into(),
        };

        Duration::seconds(spacing_seconds)
    }

    /// Returns the target block spacing for `network` and `height`.
    ///
    /// See [`NetworkUpgrade::target_spacing`] for details.
    pub fn target_spacing_for_height(network: &Network, height: block::Height) -> Duration {
        NetworkUpgrade::current(network, height).target_spacing()
    }

    /// Returns all the target block spacings for `network` and the heights where they start.
    pub fn target_spacings(
        network: &Network,
    ) -> impl Iterator<Item = (block::Height, Duration)> + '_ {
        [
            (NetworkUpgrade::Genesis, PRE_BLOSSOM_POW_TARGET_SPACING),
            (
                NetworkUpgrade::Blossom,
                POST_BLOSSOM_POW_TARGET_SPACING.into(),
            ),
            (NetworkUpgrade::Nu7, POST_NU7_POW_TARGET_SPACING.into()),
            (NetworkUpgrade::Nu7_1, POST_NU7_1_POW_TARGET_SPACING.into()),
        ]
        .into_iter()
        .filter_map(move |(upgrade, spacing_seconds)| {
            let activation_height = upgrade.activation_height(network)?;
            let target_spacing = Duration::seconds(spacing_seconds);
            Some((activation_height, target_spacing))
        })
    }

    /// Returns the minimum difficulty block spacing for `network` and `height`.
    /// Returns `None` if the testnet minimum difficulty consensus rule is not active.
    ///
    /// Uses six target spacings before NU7, as specified by ZIP 208, and 18
    /// target spacings from NU7 onwards on Testnet.
    pub fn minimum_difficulty_spacing_for_height(
        network: &Network,
        height: block::Height,
    ) -> Option<Duration> {
        match (network, height) {
            // TODO: Move `TESTNET_MINIMUM_DIFFICULTY_START_HEIGHT` to a field on testnet::Parameters (#8364)
            (Network::Testnet(_params), height)
                if height < TESTNET_MINIMUM_DIFFICULTY_START_HEIGHT =>
            {
                None
            }
            (Network::Mainnet, _) => None,
            (Network::Testnet(_params), _) => {
                let network_upgrade = NetworkUpgrade::current(network, height);
                let multiplier = if network_upgrade >= NetworkUpgrade::Nu7 {
                    POST_NU7_TESTNET_MINIMUM_DIFFICULTY_GAP_MULTIPLIER
                } else {
                    PRE_NU7_TESTNET_MINIMUM_DIFFICULTY_GAP_MULTIPLIER
                };
                Some(network_upgrade.target_spacing() * multiplier)
            }
        }
    }

    /// Returns true if the gap between `block_time` and `previous_block_time` is
    /// greater than the Testnet minimum difficulty time gap. This time gap
    /// depends on the `network` and `block_height`.
    ///
    /// Returns false on Mainnet, when `block_height` is less than the minimum
    /// difficulty start height, and when the time gap is too small.
    ///
    /// `block_time` can be less than, equal to, or greater than
    /// `previous_block_time`, because block times are provided by miners.
    ///
    /// Implements the Testnet minimum difficulty adjustment from ZIPs 205 and 208.
    ///
    /// Spec Note: Some parts of ZIPs 205 and 208 previously specified an incorrect
    /// check for the time gap. This function implements the correct "greater than"
    /// check.
    pub fn is_testnet_min_difficulty_block(
        network: &Network,
        block_height: block::Height,
        block_time: DateTime<Utc>,
        previous_block_time: DateTime<Utc>,
    ) -> bool {
        let block_time_gap = block_time - previous_block_time;
        if let Some(min_difficulty_gap) =
            NetworkUpgrade::minimum_difficulty_spacing_for_height(network, block_height)
        {
            block_time_gap > min_difficulty_gap
        } else {
            false
        }
    }

    /// Returns the averaging window for difficulty threshold arithmetic mean
    /// calculations.
    ///
    /// `PoWAveragingWindow` in ZIP 218, which widens the window at NU7, and
    /// ZIP 223, which widens it again at NU7.1.
    pub fn averaging_window(&self) -> usize {
        match self {
            Genesis | BeforeOverwinter | Overwinter | Sapling | Blossom | Heartwood | Canopy
            | Nu5 | Nu6 | Nu6_1 | Nu6_2 | Nu6_3 => PRE_NU7_POW_AVERAGING_WINDOW,
            Nu7 => POST_NU7_POW_AVERAGING_WINDOW,
            Nu7_1 => POST_NU7_1_POW_AVERAGING_WINDOW,

            #[cfg(zcash_unstable = "zfuture")]
            ZFuture => POST_NU7_1_POW_AVERAGING_WINDOW,
        }
    }

    /// Returns the difficulty averaging window at the selected network height.
    ///
    /// See [`NetworkUpgrade::averaging_window`] for details.
    pub fn averaging_window_for_height(network: &Network, height: block::Height) -> usize {
        NetworkUpgrade::current(network, height).averaging_window()
    }

    /// Returns the averaging window timespan for the network upgrade.
    ///
    /// `AveragingWindowTimespan` from the Zcash specification.
    pub fn averaging_window_timespan(&self) -> Duration {
        self.target_spacing() * self.averaging_window().try_into().expect("fits in i32")
    }

    /// Returns the per-block shielded limits at `height` on `network`, or `None`
    /// before NU7, where no limits apply.
    ///
    /// ZIP 218 sets the limits at NU7, and ZIP 223 scales the action limits and
    /// the global budget by 4/5 at NU7.1.
    pub fn shielded_block_limits(
        network: &Network,
        height: block::Height,
    ) -> Option<ShieldedBlockLimits> {
        let upgrade = NetworkUpgrade::current(network, height);
        if upgrade >= NetworkUpgrade::Nu7_1 {
            Some(ShieldedBlockLimits {
                orchard_protocol_actions: POST_NU7_1_ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
                sapling_ios: POST_NU7_1_SAPLING_BLOCK_IO_LIMIT,
                sprout_joinsplits: SPROUT_BLOCK_JOINSPLIT_LIMIT,
                global_shielded_budget: POST_NU7_1_GLOBAL_SHIELDED_BUDGET,
            })
        } else if upgrade >= NetworkUpgrade::Nu7 {
            Some(ShieldedBlockLimits {
                orchard_protocol_actions: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
                sapling_ios: SAPLING_BLOCK_IO_LIMIT,
                sprout_joinsplits: SPROUT_BLOCK_JOINSPLIT_LIMIT,
                global_shielded_budget: GLOBAL_SHIELDED_BUDGET,
            })
        } else {
            None
        }
    }

    /// Returns `true` if NU7's consensus rules apply at `height` on `network`.
    ///
    /// This is `IsNU7Activated(height)` from ZIP 218. It treats every upgrade
    /// after NU7 as NU7-active, including upgrades that share or replace NU7's
    /// activation height. Networks that configure neither NU7 nor a later
    /// upgrade never activate it.
    pub fn is_nu7_active(network: &Network, height: block::Height) -> bool {
        NetworkUpgrade::current(network, height) >= NetworkUpgrade::Nu7
    }

    /// Returns the averaging window timespan for `network` and `height`.
    ///
    /// See [`NetworkUpgrade::averaging_window_timespan`] for details.
    pub fn averaging_window_timespan_for_height(
        network: &Network,
        height: block::Height,
    ) -> Duration {
        NetworkUpgrade::current(network, height).averaging_window_timespan()
    }

    /// Returns an iterator over [`NetworkUpgrade`] variants.
    pub fn iter() -> impl DoubleEndedIterator<Item = NetworkUpgrade> {
        NETWORK_UPGRADES.iter().copied()
    }
}

impl From<zcash_protocol::consensus::NetworkUpgrade> for NetworkUpgrade {
    fn from(nu: zcash_protocol::consensus::NetworkUpgrade) -> Self {
        match nu {
            zcash_protocol::consensus::NetworkUpgrade::Overwinter => Self::Overwinter,
            zcash_protocol::consensus::NetworkUpgrade::Sapling => Self::Sapling,
            zcash_protocol::consensus::NetworkUpgrade::Blossom => Self::Blossom,
            zcash_protocol::consensus::NetworkUpgrade::Heartwood => Self::Heartwood,
            zcash_protocol::consensus::NetworkUpgrade::Canopy => Self::Canopy,
            zcash_protocol::consensus::NetworkUpgrade::Nu5 => Self::Nu5,
            zcash_protocol::consensus::NetworkUpgrade::Nu6 => Self::Nu6,
            zcash_protocol::consensus::NetworkUpgrade::Nu6_1 => Self::Nu6_1,
            zcash_protocol::consensus::NetworkUpgrade::Nu6_2 => Self::Nu6_2,
            zcash_protocol::consensus::NetworkUpgrade::Nu6_3 => Self::Nu6_3,
            zcash_protocol::consensus::NetworkUpgrade::Nu7 => Self::Nu7,
            zcash_protocol::consensus::NetworkUpgrade::Nu7_1 => Self::Nu7_1,
            #[cfg(zcash_unstable = "zfuture")]
            zcash_protocol::consensus::NetworkUpgrade::ZFuture => Self::ZFuture,
        }
    }
}

impl ConsensusBranchId {
    /// The value used by `zcashd` RPCs for missing consensus branch IDs.
    ///
    /// # Consensus
    ///
    /// This value must only be used in RPCs.
    ///
    /// The consensus rules handle missing branch IDs by rejecting blocks and transactions,
    /// so this substitute value must not be used in consensus-critical code.
    pub const RPC_MISSING_ID: ConsensusBranchId = ConsensusBranchId(0);

    /// Returns the current consensus branch id for `network` and `height`.
    ///
    /// Returns None if the network has no branch id at this height.
    pub fn current(network: &Network, height: block::Height) -> Option<ConsensusBranchId> {
        NetworkUpgrade::current(network, height).branch_id()
    }
}

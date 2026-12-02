//! Calculations for Block Subsidy and Funding Streams
//!
//! This module contains the consensus parameters which are required for
//! verification.
//!
//! Some consensus parameters change based on network upgrades. Each network
//! upgrade happens at a particular block height. Some parameters have a value
//! (or function) before the upgrade height, at the upgrade height, and after
//! the upgrade height. (For example, the value of the reserved field in the
//! block header during the Heartwood upgrade.)
//!
//! Typically, consensus parameters are accessed via a function that takes a
//! `Network` and `block::Height`.

pub(crate) mod constants;
mod fees;

pub use fees::miner_fee_share;

use std::{collections::HashMap, sync::OnceLock};

use chrono::Duration;

use crate::{
    amount::{self, Amount, DeferredPoolBalanceChange, NegativeAllowed, NonNegative, MAX_MONEY},
    block::{Height, HeightDiff},
    parameters::{
        Network, NetworkUpgrade, NU7_POW_TARGET_SPACING_RATIO, POST_BLOSSOM_POW_TARGET_SPACING,
        POST_NU7_1_POW_TARGET_SPACING, POST_NU7_POW_TARGET_SPACING,
    },
    transparent,
};

use constants::{
    mainnet, testnet, BLOSSOM_POW_TARGET_SPACING_RATIO, FDLDF_SPECIFICATION,
    FUNDING_STREAM_RECEIVER_DENOMINATOR, FUNDING_STREAM_SPECIFICATION, LOCKBOX_SPECIFICATION,
    MAX_BLOCK_SUBSIDY, POST_BLOSSOM_HALVING_INTERVAL, PRE_BLOSSOM_HALVING_INTERVAL,
};

/// The funding stream receiver categories.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum FundingStreamReceiver {
    /// The Electric Coin Company (Bootstrap Foundation) funding stream.
    #[serde(rename = "ECC")]
    Ecc,

    /// The Zcash Foundation funding stream.
    ZcashFoundation,

    /// The Major Grants (Zcash Community Grants) funding stream.
    MajorGrants,

    /// The deferred pool contribution, see [ZIP-1015](https://zips.z.cash/zip-1015) for more details.
    Deferred,

    /// The Future Dev and Legal Defense Fund Lockbox, which takes over the Major Grants share
    /// from NU7.1 activation, as the FDLDF draft specifies. Like [`Self::Deferred`], it pays no
    /// coinbase output.
    #[serde(rename = "FDLDF")]
    Fdldf,
}

impl FundingStreamReceiver {
    /// Returns a human-readable name and a specification URL for the receiver, as described in
    /// [ZIP-1014] and [`zcashd`] before NU6. After NU6, the specification is in the [ZIP-1015],
    /// except for the FDLDF lockbox, which links to its draft.
    ///
    /// [ZIP-1014]: https://zips.z.cash/zip-1014#abstract
    /// [`zcashd`]: https://github.com/zcash/zcash/blob/3f09cfa00a3c90336580a127e0096d99e25a38d6/src/consensus/funding.cpp#L13-L32
    /// [ZIP-1015]: https://zips.z.cash/zip-1015
    pub fn info(&self, is_post_nu6: bool) -> (&'static str, &'static str) {
        let name = match self {
            FundingStreamReceiver::Ecc => "Electric Coin Company",
            FundingStreamReceiver::ZcashFoundation => "Zcash Foundation",
            FundingStreamReceiver::MajorGrants if is_post_nu6 => "Zcash Community Grants NU6",
            FundingStreamReceiver::MajorGrants => "Major Grants",
            FundingStreamReceiver::Deferred => "Lockbox NU6",
            FundingStreamReceiver::Fdldf => "Future Dev and Legal Defense Fund Lockbox",
        };
        let specification = match self {
            FundingStreamReceiver::Fdldf => FDLDF_SPECIFICATION,
            _ if is_post_nu6 => LOCKBOX_SPECIFICATION,
            _ => FUNDING_STREAM_SPECIFICATION,
        };

        (name, specification)
    }

    /// Returns true if this [`FundingStreamReceiver`] is [`FundingStreamReceiver::Deferred`].
    pub fn is_deferred(&self) -> bool {
        matches!(self, Self::Deferred)
    }

    /// Returns true if this receiver is paid into a lockbox's chain value pool, so it has no
    /// addresses and pays no coinbase output.
    pub fn is_lockbox(&self) -> bool {
        matches!(self, Self::Deferred | Self::Fdldf)
    }
}

/// Funding stream recipients and height ranges.
#[derive(Deserialize, Clone, Debug, Eq, PartialEq)]
pub struct FundingStreams {
    /// Start and end Heights for funding streams
    /// as described in [protocol specification §7.10.1][7.10.1].
    ///
    /// [7.10.1]: https://zips.z.cash/protocol/protocol.pdf#zip214fundingstreams
    height_range: std::ops::Range<Height>,
    /// Funding stream recipients by [`FundingStreamReceiver`].
    recipients: HashMap<FundingStreamReceiver, FundingStreamRecipient>,
}

impl FundingStreams {
    /// Creates a new [`FundingStreams`].
    pub fn new(
        height_range: std::ops::Range<Height>,
        recipients: HashMap<FundingStreamReceiver, FundingStreamRecipient>,
    ) -> Self {
        Self {
            height_range,
            recipients,
        }
    }

    /// Creates a new empty [`FundingStreams`] representing no funding streams.
    pub fn empty() -> Self {
        Self::new(Height::MAX..Height::MAX, HashMap::new())
    }

    /// Returns height range where these [`FundingStreams`] should apply.
    pub fn height_range(&self) -> &std::ops::Range<Height> {
        &self.height_range
    }

    /// Moves the end height of a ZIP 214 Revision 2 funding stream to the ZIP 218 third
    /// halving, as ZIP 214 Revision 3 specifies. The start height stays as specified.
    ///
    /// See [`nu7_adjusted_funding_stream_height`].
    ///
    /// # Panics
    ///
    /// If the moved end height is above [`Height::MAX`]. Built-in funding stream heights are far
    /// below `Height::MAX / NU7_POW_TARGET_SPACING_RATIO`, so this cannot happen for them.
    pub(crate) fn with_nu7_adjusted_end_height(mut self, nu7_activation: Option<Height>) -> Self {
        self.height_range.end =
            nu7_adjusted_funding_stream_height(self.height_range.end, nu7_activation)
                .expect("built-in funding stream end heights stay below Height::MAX after NU7");
        self
    }

    /// Moves an end height above NU7.1 so the stream ends at the same time with ZIP 223's
    /// 20 second spacing. Apply it after [`Self::with_nu7_adjusted_end_height`].
    ///
    /// See [`nu7_1_adjusted_funding_stream_height`].
    ///
    /// # Panics
    ///
    /// If the moved end height is above [`Height::MAX`], which built-in heights can't reach.
    pub(crate) fn with_nu7_1_adjusted_end_height(
        mut self,
        nu7_1_activation: Option<Height>,
    ) -> Self {
        self.height_range.end =
            nu7_1_adjusted_funding_stream_height(self.height_range.end, nu7_1_activation)
                .expect("built-in funding stream end heights stay below Height::MAX after NU7.1");
        self
    }

    /// Applies the FDLDF draft at NU7.1 activation `A`: the Major Grants share ends at `A`, and
    /// from `A` to the end of this range the same share goes to [`FundingStreamReceiver::Fdldf`].
    /// The other recipients don't change. Apply it after [`Self::with_nu7_1_adjusted_end_height`].
    ///
    /// Returns these streams, ending at `A` if they span it, and the FDLDF streams from `A` if
    /// they're separate. Without NU7.1 or a Major Grants recipient, or with `A` at or after the
    /// end, nothing changes. With `A` at or before the start, the whole range pays FDLDF.
    pub(crate) fn with_fdldf_split(self, nu7_1_activation: Option<Height>) -> (Self, Option<Self>) {
        let (Some(nu7_1_activation), Some(numerator)) = (
            nu7_1_activation.filter(|activation| *activation < self.height_range.end),
            self.recipient(FundingStreamReceiver::MajorGrants)
                .map(FundingStreamRecipient::numerator),
        ) else {
            return (self, None);
        };

        let mut fdldf_recipients = self.recipients.clone();
        fdldf_recipients.remove(&FundingStreamReceiver::MajorGrants);
        fdldf_recipients.insert(
            FundingStreamReceiver::Fdldf,
            FundingStreamRecipient::new::<[&str; 0], &str>(numerator, []),
        );

        if nu7_1_activation <= self.height_range.start {
            return (Self::new(self.height_range, fdldf_recipients), None);
        }

        // Open decision: the FDLDF draft ends this stream at E, the third halving under 25 second
        // blocks (6,132,390 on Mainnet), and ZIP 223 hasn't said how funding stream ends move at
        // NU7.1. This keeps the end that `with_nu7_1_adjusted_end_height` moved, rounding up, so
        // the FDLDF stream ends on the same date as the Major Grants stream it replaces.
        let fdldf = Self::new(nu7_1_activation..self.height_range.end, fdldf_recipients);
        let mut grants = self;
        grants.height_range.end = nu7_1_activation;

        (grants, Some(fdldf))
    }

    /// Returns recipients of these [`FundingStreams`].
    pub fn recipients(&self) -> &HashMap<FundingStreamReceiver, FundingStreamRecipient> {
        &self.recipients
    }

    /// Returns a recipient with the provided receiver.
    pub fn recipient(&self, receiver: FundingStreamReceiver) -> Option<&FundingStreamRecipient> {
        self.recipients.get(&receiver)
    }

    /// Accepts a target number of addresses that all recipients of this funding stream
    /// except the lockbox receivers should have.
    ///
    /// Extends the addresses for all funding stream recipients by repeating their
    /// existing addresses until reaching the provided target number of addresses.
    pub fn extend_recipient_addresses(&mut self, target_len: usize) {
        for (receiver, recipient) in &mut self.recipients {
            if receiver.is_lockbox() {
                continue;
            }

            recipient.extend_addresses(target_len);
        }
    }
}

/// A funding stream recipient as specified in [protocol specification §7.10.1][7.10.1]
///
/// [7.10.1]: https://zips.z.cash/protocol/protocol.pdf#zip214fundingstreams
#[derive(Deserialize, Clone, Debug, Eq, PartialEq)]
pub struct FundingStreamRecipient {
    /// The numerator for each funding stream receiver category
    /// as described in [protocol specification §7.10.1][7.10.1].
    ///
    /// [7.10.1]: https://zips.z.cash/protocol/protocol.pdf#zip214fundingstreams
    numerator: u64,
    /// Addresses for the funding stream recipient
    addresses: Vec<transparent::Address>,
}

impl FundingStreamRecipient {
    /// Creates a new [`FundingStreamRecipient`].
    pub fn new<I, T>(numerator: u64, addresses: I) -> Self
    where
        T: ToString,
        I: IntoIterator<Item = T>,
    {
        Self {
            numerator,
            addresses: addresses
                .into_iter()
                .map(|addr| {
                    let addr = addr.to_string();
                    addr.parse()
                        .expect("funding stream address must deserialize")
                })
                .collect(),
        }
    }

    /// Returns the numerator for this funding stream.
    pub fn numerator(&self) -> u64 {
        self.numerator
    }

    /// Returns the receiver of this funding stream.
    pub fn addresses(&self) -> &[transparent::Address] {
        &self.addresses
    }

    /// Accepts a target number of addresses that this recipient should have.
    ///
    /// Extends the addresses for this funding stream recipient by repeating
    /// existing addresses until reaching the provided target number of addresses.
    ///
    /// # Panics
    ///
    /// If there are no recipient addresses.
    pub fn extend_addresses(&mut self, target_len: usize) {
        assert!(
            !self.addresses.is_empty(),
            "cannot extend addresses for empty recipient"
        );

        self.addresses = self
            .addresses
            .iter()
            .cycle()
            .take(target_len)
            .cloned()
            .collect();
    }
}

/// Functionality specific to block subsidy-related consensus rules
pub trait ParameterSubsidy {
    /// Returns `FirstHalvingHeight`, which anchors funding stream address periods,
    /// as described in [protocol specification §7.10][7.10].
    ///
    /// This is the first halving height, except on configured networks whose first halving
    /// comes after NU7.1: they leave NU7.1's spacing out, so this can be below
    /// `height_for_halving(1, network)`.
    ///
    /// [7.10]: <https://zips.z.cash/protocol/protocol.pdf#fundingstreams>
    fn height_for_first_halving(&self) -> Height;

    /// Returns the halving interval after Blossom
    fn post_blossom_halving_interval(&self) -> HeightDiff;

    /// Returns the halving interval before Blossom
    fn pre_blossom_halving_interval(&self) -> HeightDiff;

    /// Returns the address change interval for funding streams
    /// as described in [protocol specification §7.10][7.10].
    ///
    /// > FSRecipientChangeInterval := PostBlossomHalvingInterval / 48
    ///
    /// [7.10]: https://zips.z.cash/protocol/protocol.pdf#zip214fundingstreams
    fn funding_stream_address_change_interval(&self) -> HeightDiff;

    /// Returns the NU7 activation height, where ZIP 218's 25 second target spacing starts.
    ///
    /// Returns `None` when the network has no NU7 activation height.
    fn nu7_activation_height(&self) -> Option<Height> {
        None
    }

    /// Returns the NU7.1 activation height, where ZIP 223's 20 second target spacing starts.
    ///
    /// Returns `None` when the network has no NU7.1 activation height.
    fn nu7_1_activation_height(&self) -> Option<Height> {
        None
    }

    /// Returns the expected public seed or configured override, or zero when unset.
    /// State derives the actual seed from monetary pools unless a configured override applies.
    fn initial_nsm_value_balance(&self) -> Amount<NonNegative>;
}

/// Network methods related to Block Subsidy and Funding Streams
impl ParameterSubsidy for Network {
    fn height_for_first_halving(&self) -> Height {
        // First halving on Mainnet is at Canopy
        // while in Testnet is at block constant height of `1_116_000`
        // <https://zips.z.cash/protocol/protocol.pdf#zip214fundingstreams>
        //
        // Regtest and configured testnets derive it, because their target
        // spacings, including the 25 second spacing after NU7, set the height.
        // See `first_halving_height_without_nu7_1` for why NU7.1's spacing doesn't.
        match self {
            Network::Mainnet => NetworkUpgrade::Canopy
                .activation_height(self)
                .expect("canopy activation height should be available"),
            Network::Testnet(params) => {
                if params.is_default_testnet() {
                    testnet::FIRST_HALVING
                } else {
                    first_halving_height_without_nu7_1(self)
                        .expect("first halving height should be available")
                }
            }
        }
    }

    fn post_blossom_halving_interval(&self) -> HeightDiff {
        match self {
            Network::Mainnet => POST_BLOSSOM_HALVING_INTERVAL,
            Network::Testnet(params) => params.post_blossom_halving_interval(),
        }
    }

    fn pre_blossom_halving_interval(&self) -> HeightDiff {
        match self {
            Network::Mainnet => PRE_BLOSSOM_HALVING_INTERVAL,
            Network::Testnet(params) => params.pre_blossom_halving_interval(),
        }
    }

    fn funding_stream_address_change_interval(&self) -> HeightDiff {
        self.post_blossom_halving_interval() / 48
    }

    fn nu7_activation_height(&self) -> Option<Height> {
        // `halving` starts the 25 second era at this height too, through
        // `NetworkUpgrade::target_spacings`.
        NetworkUpgrade::Nu7.activation_height(self)
    }

    fn nu7_1_activation_height(&self) -> Option<Height> {
        NetworkUpgrade::Nu7_1.activation_height(self)
    }

    fn initial_nsm_value_balance(&self) -> Amount<NonNegative> {
        match self {
            Network::Mainnet => mainnet::INITIAL_NSM_VALUE_BALANCE,
            Network::Testnet(params) => params.initial_nsm_value_balance(),
        }
    }
}

/// Returns the address change period
/// as described in [protocol specification §7.10][7.10], amended for ZIP 218.
///
/// Before NU7 activation, or on a network without NU7, this is the specification's
///
/// > AddressPeriod(height) := floor((height + PostBlossomHalvingInterval − FirstHalvingHeight)
/// > / FSRecipientChangeInterval)
///
/// ZIP 218 multiplies the number of blocks per halving by `NU7PoWTargetSpacingRatio` at NU7
/// activation `A`, but keeps `FSRecipientChangeInterval`. From `A` on, the period therefore
/// advances once every `NU7PoWTargetSpacingRatio · FSRecipientChangeInterval` blocks:
///
/// > AddressPeriod(height) := floor((NU7PoWTargetSpacingRatio · (A + PostBlossomHalvingInterval
/// > − FirstHalvingHeight) + (height − A)) / (NU7PoWTargetSpacingRatio · FSRecipientChangeInterval))
///
/// Both cases agree at `A`. A funding stream boundary that
/// [`nu7_adjusted_funding_stream_height`] moves keeps its old address period, so a stream
/// needs the same number of recipient addresses after ZIP 218 as before it.
///
/// From NU7.1 activation `A20`, the period advances with elapsed target time at ZIP 223's
/// 20 second spacing, keeping its progress at `A20`. In seconds of target time:
///
/// > AddressPeriod(height) := floor((75 · (A + PostBlossomHalvingInterval − FirstHalvingHeight)
/// > + 25 · (A20 − A) + 20 · (height − A20)) / (75 · FSRecipientChangeInterval))
///
/// A boundary that [`nu7_1_adjusted_funding_stream_height`] moves keeps its old address
/// period too.
///
/// [7.10]: https://zips.z.cash/protocol/protocol.pdf#fundingstreams
pub fn funding_stream_address_period<N: ParameterSubsidy>(
    height: Height,
    network: &N,
) -> HeightDiff {
    // Spec equation: `address_period = floor((height -
    // (height_for_halving(1) - post_blossom_halving_interval)) /
    // funding_stream_address_change_interval)`,
    // <https://zips.z.cash/protocol/protocol.pdf#fundingstreams>
    //
    // Note that the brackets make it so the post-Blossom halving interval is
    // added to the total.
    let period_offset = |height: Height| {
        height - network.height_for_first_halving() + network.post_blossom_halving_interval()
    };
    let change_interval = network.funding_stream_address_change_interval();

    // `div_euclid` matches the specification's floor because the interval is
    // positive. The regression test uses a height one block before the
    // address-period anchor: its numerator is -1, so `/` would truncate it
    // to 0 rather than floor it to -1.
    match (
        network.nu7_activation_height(),
        network.nu7_1_activation_height(),
    ) {
        (Some(nu7_activation), Some(nu7_1_activation)) if height >= nu7_1_activation => {
            let blossom = HeightDiff::from(POST_BLOSSOM_POW_TARGET_SPACING);
            let nu7 = HeightDiff::from(POST_NU7_POW_TARGET_SPACING);
            let nu7_1 = HeightDiff::from(POST_NU7_1_POW_TARGET_SPACING);
            (blossom * period_offset(nu7_activation)
                + nu7 * (nu7_1_activation - nu7_activation)
                + nu7_1 * (height - nu7_1_activation))
                .div_euclid(blossom * change_interval)
        }
        (Some(nu7_activation), _) if height >= nu7_activation => {
            let ratio = HeightDiff::from(NU7_POW_TARGET_SPACING_RATIO);
            (ratio * period_offset(nu7_activation) + (height - nu7_activation))
                .div_euclid(ratio * change_interval)
        }
        _ => period_offset(height).div_euclid(change_interval),
    }
}

/// Returns the height that a funding stream end height moves to under ZIP 218.
///
/// ZIP 218 shortens the target spacing at NU7 activation `A` from 75 to 25 seconds, so the
/// halvings after `A` move to keep their dates. [ZIP 1016] ends the ZIP 214 Revision 2 funding
/// streams at the third halving, so ZIP 214 Revision 3 ([zips#1370]) moves an end height above
/// `A` to
///
/// > A + NU7PoWTargetSpacingRatio · (height − A)
///
/// which is `HeightForHalving(3)` for the Revision 2 end heights. End heights at or below `A`,
/// and all end heights on a network without NU7, stay where they are.
///
/// Returns `None` if the moved height is above [`Height::MAX`].
///
/// [ZIP 1016]: https://zips.z.cash/zip-1016
/// [zips#1370]: https://github.com/zcash/zips/pull/1370
pub fn nu7_adjusted_funding_stream_height(
    height: Height,
    nu7_activation: Option<Height>,
) -> Option<Height> {
    let Some(nu7_activation) = nu7_activation.filter(|nu7_activation| *nu7_activation < height)
    else {
        return Some(height);
    };

    (height.0 - nu7_activation.0)
        .checked_mul(NU7_POW_TARGET_SPACING_RATIO)
        .and_then(|blocks| nu7_activation.0.checked_add(blocks))
        .map(Height)
        .filter(|height| *height <= Height::MAX)
}

/// Returns the height that a funding stream end height moves to under ZIP 223.
///
/// ZIP 223 shortens the target spacing at NU7.1 activation `A20` from 25 to 20 seconds, so
/// an end height above `A20`, already moved by [`nu7_adjusted_funding_stream_height`], moves
/// to `A20 + 5/4 · (height − A20)` to keep its date. ZIP 223 doesn't say how to round that
/// yet. This rounds up, so a stream that ends at the third halving still ends at
/// `HeightForHalving(3)`. End heights at or below `A20`, and all end heights on a network
/// without NU7.1, stay where they are.
///
/// Returns `None` if the moved height is above [`Height::MAX`].
pub fn nu7_1_adjusted_funding_stream_height(
    height: Height,
    nu7_1_activation: Option<Height>,
) -> Option<Height> {
    let Some(nu7_1_activation) =
        nu7_1_activation.filter(|nu7_1_activation| *nu7_1_activation < height)
    else {
        return Some(height);
    };

    let blocks = u64::from(height.0 - nu7_1_activation.0) * u64::from(POST_NU7_POW_TARGET_SPACING);
    let moved =
        u64::from(nu7_1_activation.0) + blocks.div_ceil(u64::from(POST_NU7_1_POW_TARGET_SPACING));
    u32::try_from(moved)
        .ok()
        .map(Height)
        .filter(|height| *height <= Height::MAX)
}

/// The first block height of the halving at the provided halving index for a network.
///
/// See `Halving(height)`, as described in [protocol specification §7.8][7.8]
///
/// [7.8]: https://zips.z.cash/protocol/protocol.pdf#subsidies
pub fn height_for_halving(halving: u32, network: &Network) -> Option<Height> {
    first_height_with_halving(halving, |height| self::halving(height, network))
}

/// Returns the first height where the monotonic `halving_at` reaches `halving`, or `None`
/// if it never does.
fn first_height_with_halving(halving: u32, halving_at: impl Fn(Height) -> u32) -> Option<Height> {
    if halving == 0 {
        return Some(Height(0));
    }

    if halving_at(Height::MAX) < halving {
        return None;
    }

    // Search the complete height domain so this inverse automatically includes
    // every target-spacing era.
    let mut low = Height::MIN.0;
    let mut high = Height::MAX.0;
    while low < high {
        let middle = low + (high - low) / 2;
        if halving_at(Height(middle)) < halving {
            low = middle + 1;
        } else {
            high = middle;
        }
    }

    Some(Height(low))
}

/// Returns `HeightForHalving(1)` on `network`'s target spacing schedule without ZIP 223's
/// NU7.1 spacing.
///
/// `FirstHalvingHeight` anchors every funding stream address period. When the first halving
/// comes after NU7.1, which only Regtest and custom networks reach, scheduling NU7.1 would
/// otherwise move it and change address periods below NU7.1, while ZIP 223 must not change
/// earlier rules. Leaving NU7.1 out keeps those periods, and the period still counts on from
/// NU7.1 at 20 seconds. Founders reward heights are below Canopy, so their check doesn't
/// change.
///
/// ZIP 223 doesn't define `FirstHalvingHeight` for this case yet, so this is a placeholder.
/// The alternative is ZIP 207's `HeightForHalving(1)` on the whole schedule.
fn first_halving_height_without_nu7_1(network: &Network) -> Option<Height> {
    first_height_with_halving(1, |height| {
        halving_over_eras(
            height,
            network,
            NetworkUpgrade::target_spacing_eras(network)
                .filter(|(upgrade, _, _)| *upgrade != NetworkUpgrade::Nu7_1)
                .map(|(_, start, spacing)| (start, spacing)),
        )
    })
}

/// Returns the `fs.Value(height)` for each stream receiver
/// as described in [protocol specification §7.8][7.8]
///
/// [7.8]: https://zips.z.cash/protocol/protocol.pdf#subsidies
pub fn funding_stream_values(
    height: Height,
    network: &Network,
    expected_block_subsidy: Amount<NonNegative>,
) -> Result<HashMap<FundingStreamReceiver, Amount<NonNegative>>, amount::Error> {
    let mut results = HashMap::new();

    if expected_block_subsidy.is_zero() {
        return Ok(results);
    }

    if NetworkUpgrade::current(network, height) >= NetworkUpgrade::Canopy {
        let funding_streams = network.funding_streams(height);
        if let Some(funding_streams) = funding_streams {
            for (&receiver, recipient) in funding_streams.recipients() {
                // - Spec equation: `fs.value = floor(block_subsidy(height)*(fs.numerator/fs.denominator))`:
                //   https://zips.z.cash/protocol/protocol.pdf#subsidies
                // - In Rust, "integer division rounds towards zero":
                //   https://doc.rust-lang.org/stable/reference/expressions/operator-expr.html#arithmetic-and-logical-binary-operators
                //   This is the same as `floor()`, because these numbers are all positive.
                let amount_value = ((expected_block_subsidy * recipient.numerator())?
                    / FUNDING_STREAM_RECEIVER_DENOMINATOR)?;

                results.insert(receiver, amount_value);
            }
        }
    }

    Ok(results)
}

/// Returns the block's changes to the lockbox chain value pools: its
/// [`FundingStreamReceiver::Deferred`] funding stream minus any NU6.1 one-time
/// lockbox disbursement, and its [`FundingStreamReceiver::Fdldf`] funding stream.
///
/// `nsm_value_balance` is the parent block's NSM value balance, which [`block_subsidy`]
/// needs at ZIP 234 heights.
pub fn deferred_pool_balance_change(
    height: Height,
    network: &Network,
    nsm_value_balance: Option<Amount<NonNegative>>,
) -> Result<DeferredPoolBalanceChange, SubsidyError> {
    let mut funding_streams = funding_stream_values(
        height,
        network,
        block_subsidy(height, network, nsm_value_balance)?,
    )?;
    let fdldf = funding_streams
        .remove(&FundingStreamReceiver::Fdldf)
        .unwrap_or_default()
        .constrain()?;

    funding_streams
        .remove(&FundingStreamReceiver::Deferred)
        .unwrap_or_default()
        .checked_sub(network.lockbox_disbursement_total_amount(height))
        .map(|deferred| DeferredPoolBalanceChange::new(deferred).with_fdldf(fdldf))
        .ok_or(SubsidyError::Underflow)
}

/// Block subsidy errors.
#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub enum SubsidyError {
    #[error("no coinbase transaction in block")]
    NoCoinbase,

    #[error("funding stream expected output not found")]
    FundingStreamNotFound,

    #[error("founders reward output not found")]
    FoundersRewardNotFound,

    #[error("one-time lockbox disbursement output not found")]
    OneTimeLockboxDisbursementNotFound,

    #[error("miner fees are invalid")]
    InvalidMinerFees,

    #[error("ZIP 234 block subsidy needs the NSM value balance after the parent block")]
    MissingNsmValueBalance,

    #[error(
        "issued supply exceeds the scheduled supply, so the ZIP 234 NSM value balance is negative"
    )]
    NegativeNsmValueBalance,

    #[error("NU7 halving interval must produce a positive reissuance fraction")]
    InvalidReissuanceFraction,

    #[error("addition of amounts overflowed")]
    Overflow,

    #[error("subtraction of amounts underflowed")]
    Underflow,

    #[error("unsupported height")]
    UnsupportedHeight,

    #[error("invalid amount")]
    InvalidAmount(#[from] amount::Error),
}

/// The divisor used for halvings.
///
/// `1 << Halving(height)`, as described in [protocol specification §7.8][7.8]
///
/// [7.8]: https://zips.z.cash/protocol/protocol.pdf#subsidies
///
/// Returns `None` if the divisor would overflow a `u64`.
pub fn halving_divisor(height: Height, network: &Network) -> Option<u64> {
    // Some far-future shifts can be more than 63 bits
    1u64.checked_shl(halving(height, network))
}

/// The halving index for a block height and network.
///
/// `Halving(height)`, as described in [protocol specification §7.8][7.8]
///
/// [7.8]: https://zips.z.cash/protocol/protocol.pdf#subsidies
pub fn halving(height: Height, network: &Network) -> u32 {
    halving_over_eras(height, network, NetworkUpgrade::target_spacings(network))
}

/// Returns `Halving(height)` on `network` with target spacing `eras`, given as the heights
/// where each spacing starts, in order.
fn halving_over_eras(
    height: Height,
    network: &Network,
    eras: impl Iterator<Item = (Height, Duration)>,
) -> u32 {
    let slow_start_shift = network.slow_start_shift();
    if height < slow_start_shift {
        return 0;
    }

    // Each target spacing era contributes (blocks in the era * era spacing) to a
    // running total of block seconds, which the pre-Blossom halving interval
    // measured in seconds then divides. This is the spec's segmented sum of
    // fractions with the common denominator factored out, so it stays in integer
    // arithmetic no matter how many spacing eras a network has. ZIP 218 adds a
    // third era at NU7.
    //
    // The spec's first term is `BlossomActivationHeight - SlowStartShift`
    // pre-Blossom blocks, which is negative when Blossom activates below
    // `SlowStartShift`. So the sum starts at `-SlowStartShift` pre-Blossom blocks
    // instead of clamping each era at `SlowStartShift`.
    let pre_blossom_spacing_seconds = NetworkUpgrade::Genesis.target_spacing().num_seconds();
    let mut total_block_seconds: HeightDiff =
        -HeightDiff::from(slow_start_shift.0) * pre_blossom_spacing_seconds;

    let mut eras = eras
        .filter(|(era_start, _)| *era_start <= height)
        .peekable();

    while let Some((era_start, era_spacing)) = eras.next() {
        let era_end = eras
            .peek()
            .map(|(next_start, _)| *next_start)
            .unwrap_or(height);
        total_block_seconds += (era_end - era_start) * era_spacing.num_seconds();
    }

    let pre_blossom_denominator =
        network.pre_blossom_halving_interval() * pre_blossom_spacing_seconds;

    // The sum is negative just above `SlowStartShift` when Blossom activates
    // below it. The spec's floor then gives a negative index, which has no
    // meaning, so this returns zero there.
    (total_block_seconds / pre_blossom_denominator)
        .max(0)
        .try_into()
        .expect("halving index is non-negative and fits in u32")
}

/// `ln(2)` scaled by [`BLOCK_SUBSIDY_FRACTION_DENOMINATOR`] and rounded up to a
/// multiple of 1,680,000, as specified by the [halving-preserving NSM draft].
///
/// [halving-preserving NSM draft]: https://github.com/zcash/zips/blob/60720df9e971e19d8b6f67f1869426d78c96d250/zips/draft-judah-nsm-halving-preserving-issuance.md
pub const LN2_SCALED: u128 = 6_931_680_000;

/// The NU7 subsidy fraction numerator on Mainnet and default Testnet.
pub const BLOCK_SUBSIDY_FRACTION_NUMERATOR: u128 = 1_375;

/// ZIP 223's subsidy fraction numerator from NU7.1 on Mainnet and default Testnet.
pub const POST_NU7_1_BLOCK_SUBSIDY_FRACTION_NUMERATOR: u128 = 1_100;

/// Returns `floor(LN2_SCALED / HalvingInterval(height))` for `network`.
///
/// Below NU7.1 the interval is NU7's, even for pre-NU7 heights. From NU7.1 it's ZIP 223's,
/// `5/4` of NU7's, which gives 1,100 instead of 1,375 on Mainnet. That keeps the
/// fraction reissued per day the same at 20 second spacing, apart from per-block
/// rounding.
///
/// Returns an error if the interval would round the numerator to zero.
pub fn block_subsidy_fraction_numerator(
    network: &Network,
    height: Height,
) -> Result<u128, SubsidyError> {
    let spacing = if NetworkUpgrade::current(network, height) >= NetworkUpgrade::Nu7_1 {
        POST_NU7_1_POW_TARGET_SPACING
    } else {
        POST_NU7_POW_TARGET_SPACING
    };
    // `LN2_SCALED * spacing / (PostBlossomHalvingInterval * 75)` keeps the interval exact
    // for any configured post-Blossom interval.
    let interval_blocks_times_spacing = u128::try_from(network.post_blossom_halving_interval())
        .map_err(|_| SubsidyError::InvalidReissuanceFraction)?
        * u128::from(POST_BLOSSOM_POW_TARGET_SPACING);
    (LN2_SCALED * u128::from(spacing))
        .checked_div(interval_blocks_times_spacing)
        .filter(|numerator| *numerator > 0)
        .ok_or(SubsidyError::InvalidReissuanceFraction)
}

/// The denominator of the [halving-preserving NSM draft]'s `BLOCK_SUBSIDY_FRACTION`.
///
/// [halving-preserving NSM draft]: https://github.com/zcash/zips/blob/60720df9e971e19d8b6f67f1869426d78c96d250/zips/draft-judah-nsm-halving-preserving-issuance.md
pub const BLOCK_SUBSIDY_FRACTION_DENOMINATOR: u128 = 10_000_000_000;

/// The halving era whose internal NSM reference crossing determines the proposed
/// reissuance start.
const NSM_REISSUANCE_START_HALVING: u32 = 3;

/// Calculates the proposed NSM reissuance crossing on `network`'s actual spacing
/// schedule, without activating reissuance.
///
/// The crossing is the first height after the third halving where the reference
/// NSM subsidy, assuming no funds were removed from circulation, is less than the
/// scheduled block subsidy. ZIP 218's 25-second spacing, its effect on halving
/// heights, and per-block subsidy rounding are included through `network`. From
/// NU7.1, ZIP 223's 20 second subsidy and reissuance fraction apply, so a crossing
/// before NU7.1 stays where NU7's rules put it.
///
/// Searches through [`Height::MAX`] if the fourth halving is beyond the supported
/// height range. Returns `None` when NU7 is not configured or the third halving era
/// has no crossing within the supported heights.
pub(crate) fn nsm_reissuance_crossing_height(
    network: &Network,
) -> Result<Option<Height>, SubsidyError> {
    let Some(nu7) = NetworkUpgrade::Nu7.activation_height(network) else {
        return Ok(None);
    };
    let Some(third_halving) = height_for_halving(NSM_REISSUANCE_START_HALVING, network) else {
        return Ok(None);
    };
    let run_end = match height_for_halving(NSM_REISSUANCE_START_HALVING + 1, network) {
        Some(fourth_halving) => fourth_halving
            .previous()
            .map_err(|_| SubsidyError::UnsupportedHeight)?,
        None => Height::MAX,
    };

    let first_candidate = Height(
        third_halving
            .0
            .checked_add(1)
            .ok_or(SubsidyError::Overflow)?,
    )
    .max(nu7);
    if first_candidate > run_end {
        return Ok(None);
    }

    let max_money = u128::try_from(MAX_MONEY).map_err(|_| SubsidyError::Overflow)?;

    // ZIP 223 leaves the trigger's rule text open for a second spacing change. This
    // follows its stated intent: each height uses its own scheduled subsidy and
    // reissuance fraction, and the reference reserve keeps every era's rounding.
    // Within the third halving era, both only change at NU7.1, so search each part
    // with its own values.
    let mut start = first_candidate;
    loop {
        let end = next_subsidy_boundary(start, network)
            .and_then(|boundary| boundary.previous().ok())
            .map_or(run_end, |end| end.min(run_end));
        let parent = start
            .previous()
            .map_err(|_| SubsidyError::UnsupportedHeight)?;

        if let Some(crossing) = first_nsm_crossing_in_subsidy_run(
            start.0,
            end.0,
            scheduled_issuance_zatoshis(parent, network)?,
            amount_to_u128(halving_block_subsidy(start, network)?),
            max_money,
            block_subsidy_fraction_numerator(network, start)?,
        )? {
            return Ok(Some(Height(crossing)));
        }

        if end >= run_end {
            return Ok(None);
        }
        start = end.next().map_err(|_| SubsidyError::UnsupportedHeight)?;
    }
}

/// Returns the first reference NSM crossing in a constant-subsidy run.
///
/// `supply_before_first` is the scheduled supply after the parent of `first`.
pub(super) fn first_nsm_crossing_in_subsidy_run(
    first: u32,
    run_end: u32,
    supply_before_first: u128,
    subsidy: u128,
    max_money: u128,
    numerator: u128,
) -> Result<Option<u32>, SubsidyError> {
    if first > run_end || subsidy == 0 {
        return Ok(None);
    }

    // `ceil(fraction * reserve) < subsidy` exactly when the reserve is at most
    // this threshold. Subtracting one implements the strict inequality.
    let max_reserve = subsidy
        .checked_sub(1)
        .and_then(|subsidy| subsidy.checked_mul(BLOCK_SUBSIDY_FRACTION_DENOMINATOR))
        .ok_or(SubsidyError::Overflow)?
        .checked_div(numerator)
        .ok_or(SubsidyError::InvalidReissuanceFraction)?;
    let reserve = max_money.saturating_sub(supply_before_first);
    let blocks_until_crossing = reserve.saturating_sub(max_reserve).div_ceil(subsidy);
    let crossing = u128::from(first)
        .checked_add(blocks_until_crossing)
        .ok_or(SubsidyError::Overflow)?;

    if crossing > u128::from(run_end) {
        Ok(None)
    } else {
        Ok(Some(
            u32::try_from(crossing).map_err(|_| SubsidyError::Overflow)?,
        ))
    }
}

/// Returns the NSM reissuance start height on `network`, or `None` if it is not scheduled.
///
/// NU7 activation determines the first reference crossing strictly after the third
/// halving and before the fourth halving. No crossing leaves reissuance unscheduled.
/// The result depends only on network parameters, never chain balances.
/// Reissuance never starts on a network without NU7. There is no deployment-height
/// constant or configuration override.
pub fn nsm_reissuance_height(network: &Network) -> Option<Height> {
    NetworkUpgrade::Nu7.activation_height(network)?;
    let derive = || {
        nsm_reissuance_crossing_height(network)
            .expect("validated network schedules fit the u128 crossing arithmetic")
    };
    // Block validation queries this repeatedly; immutable parameters determine the
    // result, including the absence of a crossing, so derive it only once per network.
    let start = match network {
        Network::Mainnet => {
            static MAINNET_CROSSING: OnceLock<Option<Height>> = OnceLock::new();
            *MAINNET_CROSSING.get_or_init(derive)
        }
        Network::Testnet(params) => {
            #[cfg(any(test, feature = "proptest-impl"))]
            if let Some(start) = params.test_nsm_reissuance_height() {
                return Some(start.max(NetworkUpgrade::Nu7.activation_height(network)?));
            }
            params.nsm_reissuance_crossing_height().get_or_init(derive)
        }
    }?;

    Some(start)
}

/// Converts a non-negative amount to a `u128`.
fn amount_to_u128(amount: Amount<NonNegative>) -> u128 {
    u128::try_from(i64::from(amount)).expect("non-negative amounts fit in u128")
}

/// Returns whether NSM reissuance is active on `network` at `height`.
///
/// Callers use this to decide whether to fetch the money reserve for the block subsidy.
pub fn is_zip234_active(network: &Network, height: Height) -> bool {
    nsm_reissuance_height(network).is_some_and(|start| height >= start)
}

/// Validates a signed parent NSM value balance for [`reissuance_bonus`].
///
/// The state stores a signed balance. Returns [`SubsidyError::NegativeNsmValueBalance`] if
/// the parent's chain issued more than the halving schedule.
pub fn parent_nsm_value_balance(
    nsm_value_balance: Amount<NegativeAllowed>,
) -> Result<Amount<NonNegative>, SubsidyError> {
    nsm_value_balance
        .constrain()
        .map_err(|_| SubsidyError::NegativeNsmValueBalance)
}

/// Applies the [halving-preserving NSM draft] reissuance fraction to `amount`, rounding up.
///
/// [halving-preserving NSM draft]: https://github.com/zcash/zips/blob/60720df9e971e19d8b6f67f1869426d78c96d250/zips/draft-judah-nsm-halving-preserving-issuance.md
fn reissuance_amount(
    amount: Amount<NonNegative>,
    network: &Network,
    height: Height,
) -> Result<Amount<NonNegative>, SubsidyError> {
    let subsidy = amount_to_u128(amount)
        .checked_mul(block_subsidy_fraction_numerator(network, height)?)
        .ok_or(SubsidyError::Overflow)?
        .div_ceil(BLOCK_SUBSIDY_FRACTION_DENOMINATOR);

    let subsidy = i64::try_from(subsidy).map_err(|_| SubsidyError::Overflow)?;

    Ok(Amount::try_from(subsidy)?)
}

/// Returns the reissuance bonus from the [halving-preserving NSM draft], given
/// the `NsmValueBalance` after the parent block. This is the arithmetic component
/// of `AdditionalBlockSubsidy`.
///
/// The halving schedule keeps issuing new ZEC. The bonus reissues value removed from
/// circulation. This helper does not check the reissuance activation height;
/// callers must gate its use and supply the balance from the actual parent.
/// It uses the reissuance fraction at `height`, see [`block_subsidy_fraction_numerator`].
/// A zero balance pays zero; a positive balance pays at least one zatoshi and
/// never more than that balance.
///
/// The state supplies the balance after the parent block; see
/// `Block::nsm_value_balance_change`.
///
/// [halving-preserving NSM draft]: https://github.com/zcash/zips/blob/60720df9e971e19d8b6f67f1869426d78c96d250/zips/draft-judah-nsm-halving-preserving-issuance.md
pub fn reissuance_bonus(
    nsm_value_balance: Amount<NonNegative>,
    network: &Network,
    height: Height,
) -> Result<Amount<NonNegative>, SubsidyError> {
    reissuance_amount(nsm_value_balance, network, height)
}

/// Returns `ExpectedIssuedSupply(height)` from zips#1354: the total block subsidy the
/// halving schedule issues for blocks `0..=height`. The genesis block's subsidy is zero.
///
/// The subsidy is linear in the height through the slow start, and piecewise constant
/// afterwards, changing only where a halving or a target spacing era begins. Summing over
/// those pieces is exact, and takes a bounded number of steps no matter how tall the chain
/// is.
pub fn expected_issued_supply(
    height: Height,
    net: &Network,
) -> Result<Amount<NonNegative>, SubsidyError> {
    let total = scheduled_issuance_zatoshis(height, net)?;
    let max_money = u128::try_from(MAX_MONEY).map_err(|_| SubsidyError::Overflow)?;
    Ok(Amount::try_from(
        i64::try_from(total.min(max_money)).map_err(|_| SubsidyError::Overflow)?,
    )?)
}

/// Return cumulative scheduled zatoshi without the Amount limit.
/// Migrations subtract the pre-NU7 baseline before constraining the eligible balance.
/// Custom schedules can exceed MAX_MONEY, so clamping either operand would lose value.
pub fn scheduled_issuance_zatoshis(height: Height, net: &Network) -> Result<u128, SubsidyError> {
    let slow_start_shift = u128::from(net.slow_start_shift().0);
    let slow_start_interval = u128::from(net.slow_start_interval().0);
    let height = u128::from(height.0);
    let mut total: u128 = 0;

    // The slow start issues `rate * h` below the shift and `rate * (h + 1)` from the shift
    // up to the interval, so each phase is a sum of consecutive integers.
    if slow_start_interval > 0 && slow_start_shift > 0 {
        let rate = u128::from(MAX_BLOCK_SUBSIDY) / slow_start_interval;
        let sum_from_one_through = |n: u128| n * (n + 1) / 2;

        // A short halving interval can overflow the halving divisor inside the slow start.
        // From that height on, every block subsidy is zero.
        let last_paying = first_overflowed_halving_height(net, slow_start_interval - 1)
            .map_or(slow_start_interval - 1, |cutoff| cutoff.saturating_sub(1));
        let slow_start_end = height.min(last_paying);

        // `rate * h` for h in 1..=min(slow_start_end, shift - 1).
        let first_phase_end = slow_start_end.min(slow_start_shift - 1);
        total += sum_from_one_through(first_phase_end) * rate;

        // `rate * (h + 1)` for h in shift..=slow_start_end, which is
        // `rate * k` for k in shift + 1..=slow_start_end + 1.
        if slow_start_end >= slow_start_shift {
            total += (sum_from_one_through(slow_start_end + 1)
                - sum_from_one_through(slow_start_shift))
                * rate;
        }
    }

    // After the slow start the subsidy only changes at a halving or a spacing era start,
    // so walk those boundaries and multiply each run of blocks by its subsidy.
    let mut block =
        u32::try_from(slow_start_interval.max(1)).map_err(|_| SubsidyError::Overflow)?;
    let height = u32::try_from(height).map_err(|_| SubsidyError::Overflow)?;

    while block <= height {
        // Once the halving divisor overflows, every later subsidy is zero.
        if halving_divisor(Height(block), net).is_none() {
            break;
        }
        let subsidy = u128::try_from(i64::from(halving_block_subsidy(Height(block), net)?))
            .map_err(|_| SubsidyError::Overflow)?;

        // The next boundary is whichever comes first: the end of this halving era, the
        // start of the next spacing era, or the end of the range.
        let run_end = next_subsidy_boundary(Height(block), net)
            .map(|boundary| {
                boundary
                    .previous()
                    .expect("a subsidy boundary after a block is above genesis")
                    .0
            })
            .unwrap_or(height)
            .min(height);
        let run_blocks = u128::from(run_end - block) + 1;

        total += run_blocks * subsidy;

        if run_end == height || run_end == u32::MAX {
            break;
        }
        block = run_end + 1;
    }

    Ok(total)
}

/// Returns the lowest height at or below `last` whose halving divisor overflows, if any.
fn first_overflowed_halving_height(net: &Network, last: u128) -> Option<u128> {
    let last = u32::try_from(last).ok()?;
    if halving_divisor(Height(last), net).is_some() {
        return None;
    }

    // `halving` is non-decreasing, so binary search for the first overflow.
    let (mut low, mut high) = (0, last);
    while low < high {
        let mid = low + (high - low) / 2;
        if halving_divisor(Height(mid), net).is_none() {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    Some(u128::from(low))
}

/// Returns the lowest height above `height` at which the halving block subsidy changes,
/// or `None` if it never changes again.
fn next_subsidy_boundary(height: Height, net: &Network) -> Option<Height> {
    let current_halving = halving(height, net);

    // The next spacing era, if any, starts a new run.
    let next_spacing_era = NetworkUpgrade::target_spacings(net)
        .map(|(era_start, _)| era_start)
        .find(|era_start| *era_start > height);

    // `halving` is non-decreasing, so binary search for where it next increases.
    let mut low = height.0.checked_add(1)?;
    let mut high = Height::MAX_AS_U32;
    let next_halving = if halving(Height(high), net) > current_halving {
        while low < high {
            let mid = low + (high - low) / 2;

            if halving(Height(mid), net) > current_halving {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        Some(Height(low))
    } else {
        None
    };

    match (next_spacing_era, next_halving) {
        (Some(spacing), Some(halving)) => Some(spacing.min(halving)),
        (boundary, None) | (None, boundary) => boundary,
    }
}

/// `BlockSubsidy(height)` as described in [protocol specification §7.8][7.8]
///
/// [7.8]: https://zips.z.cash/protocol/protocol.pdf#subsidies
pub fn block_subsidy(
    height: Height,
    net: &Network,
    nsm_value_balance: Option<Amount<NonNegative>>,
) -> Result<Amount<NonNegative>, SubsidyError> {
    if is_zip234_active(net, height) {
        // The caller reads the NSM value balance from the parent block, so every caller
        // that can reach a ZIP 234 height must supply it.
        let nsm_value_balance = nsm_value_balance.ok_or(SubsidyError::MissingNsmValueBalance)?;

        let halving_subsidy = halving_block_subsidy(height, net)?;
        let bonus = reissuance_bonus(nsm_value_balance, net, height)?;

        return Ok((halving_subsidy + bonus)?);
    }

    halving_block_subsidy(height, net)
}

/// `BlockSubsidy(height)` under the halving schedule, ignoring ZIP 234.
///
/// ZIP 234 issues this subsidy plus a reissuance bonus. See [`block_subsidy`].
pub fn halving_block_subsidy(
    height: Height,
    net: &Network,
) -> Result<Amount<NonNegative>, SubsidyError> {
    let Some(halving_div) = halving_divisor(height, net) else {
        return Ok(Amount::zero());
    };

    let slow_start_interval = net.slow_start_interval();

    // The `floor` fn used in the spec is implicit in Rust's division of primitive integer types.

    let amount = if height < slow_start_interval {
        let slow_start_rate = MAX_BLOCK_SUBSIDY / u64::from(slow_start_interval);

        if height < net.slow_start_shift() {
            slow_start_rate * u64::from(height)
        } else {
            slow_start_rate * (u64::from(height) + 1)
        }
    } else {
        // Each spacing era scales the per-block subsidy by
        // `current_spacing / pre_blossom_spacing`, which keeps issuance per unit of
        // wall-clock time constant across spacing changes. Blossom divides the
        // subsidy by 2, and ZIP 218 divides it by a further 3 at NU7. The casts are
        // safe because target spacings are small positive constants.
        let current_spacing_seconds =
            NetworkUpgrade::target_spacing_for_height(net, height).num_seconds() as u64;
        let pre_blossom_spacing_seconds =
            NetworkUpgrade::Genesis.target_spacing().num_seconds() as u64;

        MAX_BLOCK_SUBSIDY * current_spacing_seconds / pre_blossom_spacing_seconds / halving_div
    };

    Ok(Amount::try_from(amount)?)
}

/// `MinerSubsidy(height)` as described in [protocol specification §7.8][7.8]
///
/// [7.8]: https://zips.z.cash/protocol/protocol.pdf#subsidies
pub fn miner_subsidy(
    height: Height,
    network: &Network,
    expected_block_subsidy: Amount<NonNegative>,
) -> Result<Amount<NonNegative>, amount::Error> {
    let founders_reward = founders_reward(network, height);

    let funding_streams_sum = funding_stream_values(height, network, expected_block_subsidy)?
        .values()
        .sum::<Result<Amount<NonNegative>, _>>()?;

    expected_block_subsidy - founders_reward - funding_streams_sum
}

/// Returns the founders reward address for a given height and network as described in [§7.9].
///
/// [§7.9]: <https://zips.z.cash/protocol/protocol.pdf#foundersreward>
pub fn founders_reward_address(net: &Network, height: Height) -> Option<transparent::Address> {
    let founders_address_list = net.founder_address_list();
    let num_founder_addresses = u32::try_from(founders_address_list.len()).ok()?;
    let slow_start_shift = u32::from(net.slow_start_shift());
    let pre_blossom_halving_interval = u32::try_from(net.pre_blossom_halving_interval()).ok()?;

    let founder_address_change_interval = slow_start_shift
        .checked_add(pre_blossom_halving_interval)?
        .div_ceil(num_founder_addresses);

    let founder_address_adjusted_height =
        if NetworkUpgrade::current(net, height) < NetworkUpgrade::Blossom {
            u32::from(height)
        } else {
            NetworkUpgrade::Blossom
                .activation_height(net)
                .and_then(|h| {
                    let blossom_activation_height = u32::from(h);
                    let height = u32::from(height);

                    blossom_activation_height.checked_add(
                        height.checked_sub(blossom_activation_height)?
                            / BLOSSOM_POW_TARGET_SPACING_RATIO,
                    )
                })?
        };

    let founder_address_index =
        usize::try_from(founder_address_adjusted_height / founder_address_change_interval).ok()?;

    founders_address_list
        .get(founder_address_index)
        .and_then(|a| a.parse().ok())
}

/// `FoundersReward(height)` as described in [§7.8].
///
/// [§7.8]: <https://zips.z.cash/protocol/protocol.pdf#subsidies>
pub fn founders_reward(net: &Network, height: Height) -> Amount<NonNegative> {
    // The founders reward is 20% of the block subsidy before the first halving, and 0 afterwards.
    //
    // On custom testnets, the first halving can occur later than Canopy, which causes an
    // inconsistency in the definition of the founders reward, which should occur only before
    // Canopy, so we check if Canopy is active as well.
    if halving(height, net) < 1 && NetworkUpgrade::current(net, height) < NetworkUpgrade::Canopy {
        // The founders reward ends at the first halving, which is long before ZIP 234
        // starts, so the halving schedule is the whole subsidy here.
        halving_block_subsidy(height, net)
            .map(|subsidy| subsidy.div_exact(5))
            .expect("block subsidy must be valid for founders rewards")
    } else {
        Amount::zero()
    }
}

#[cfg(test)]
mod tests;

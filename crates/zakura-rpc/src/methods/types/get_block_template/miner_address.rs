//! The configured miner address, decoded into the receivers coinbase construction can use.

use zakura_chain::transparent::{PqLock, PqParameters};
use zcash_address::{
    unified::{self, Container},
    ConversionError, TryFromAddress, ZcashAddress,
};
use zcash_protocol::consensus::{self, NetworkType};
use zcash_transparent::address::TransparentAddress;

/// A miner address that has been checked against the network and decoded into receivers.
///
/// Shielded receivers are validated while decoding, so a malformed configured address is
/// rejected when the miner parameters are built rather than when a coinbase is constructed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MinerAddress {
    /// A transparent P2PKH or P2SH address.
    Transparent(TransparentAddress),

    /// A Sapling payment address.
    Sapling(sapling_crypto::PaymentAddress),

    /// A [ZIP 316] Unified Address, reduced to the receivers Zakura understands.
    ///
    /// [ZIP 316]: https://zips.z.cash/zip-0316
    Unified {
        /// The Orchard receiver, which is payable through Ironwood after NU6.3.
        orchard: Option<orchard::Address>,
        /// The Sapling receiver.
        sapling: Option<sapling_crypto::PaymentAddress>,
        /// The transparent receiver.
        transparent: Option<TransparentAddress>,
        /// The lock of the post-quantum (PQ) transparent receiver, which only a v7 coinbase
        /// can pay.
        pq_transparent: Option<PqLock>,
    },

    /// A [ZIP 320] transparent-source-only P2PKH address, or "TEX address".
    ///
    /// [ZIP 320]: https://zips.z.cash/zip-0320
    Tex([u8; 20]),
}

impl MinerAddress {
    /// Decodes `zaddr`, rejecting addresses for networks other than `params`.
    pub fn try_from_zcash_address<P: consensus::Parameters>(
        params: &P,
        zaddr: ZcashAddress,
    ) -> Result<Self, ConversionError<&'static str>> {
        zaddr.convert_if_network(params.network_type())
    }

    /// Returns the transparent receiver a coinbase can pay, if the address has one.
    ///
    /// A TEX address has none, because coinbases don't pay TEX addresses.
    pub fn transparent_receiver(&self) -> Option<TransparentAddress> {
        match self {
            Self::Transparent(addr) => Some(*addr),
            Self::Unified { transparent, .. } => *transparent,
            Self::Sapling(_) | Self::Tex(_) => None,
        }
    }

    /// Decodes an encoded address, returning `None` on any error.
    #[cfg(test)]
    pub(crate) fn decode<P: consensus::Parameters>(params: &P, s: &str) -> Option<Self> {
        Self::try_from_zcash_address(params, s.parse().ok()?).ok()
    }
}

impl From<TransparentAddress> for MinerAddress {
    fn from(addr: TransparentAddress) -> Self {
        Self::Transparent(addr)
    }
}

impl TryFromAddress for MinerAddress {
    type Error = &'static str;

    fn try_from_sapling(
        _net: NetworkType,
        data: [u8; 43],
    ) -> Result<Self, ConversionError<Self::Error>> {
        let addr = sapling_crypto::PaymentAddress::from_bytes(&data)
            .ok_or("Invalid Sapling payment address")?;
        Ok(Self::Sapling(addr))
    }

    fn try_from_unified(
        _net: NetworkType,
        ua: unified::Address,
    ) -> Result<Self, ConversionError<Self::Error>> {
        let mut orchard = None;
        let mut sapling = None;
        let mut transparent = None;
        let mut pq_transparent = None;

        // The unified decoder checks only receiver typecodes and lengths, so the receiver
        // bytes must be validated here instead of assumed canonical.
        for item in ua.items_as_parsed() {
            let item = match item {
                unified::Uitem::Data(receiver) => receiver,
                // The node cannot enforce an address's expiry against the blocks it
                // mines, so a miner address that carries one is refused rather than
                // paid after it lapses. The decoder has already rejected unknown
                // MUST-understand items, and the rest carry nothing a payer needs.
                unified::Uitem::Metadata(
                    unified::MetadataItem::ExpiryHeight(_) | unified::MetadataItem::ExpiryTime(_),
                ) => return Err("Unified miner address must not carry an expiry".into()),
                unified::Uitem::Metadata(_) => continue,
            };
            match item {
                unified::Receiver::Orchard(data) => {
                    orchard = Some(
                        Option::from(orchard::Address::from_raw_address_bytes(data))
                            .ok_or("Invalid Orchard receiver in Unified Address")?,
                    );
                }
                unified::Receiver::Sapling(data) => {
                    sapling = Some(
                        sapling_crypto::PaymentAddress::from_bytes(data)
                            .ok_or("Invalid Sapling receiver in Unified Address")?,
                    );
                }
                unified::Receiver::P2pkh(data) => {
                    transparent = Some(TransparentAddress::PublicKeyHash(*data));
                }
                unified::Receiver::P2sh(data) => {
                    transparent = Some(TransparentAddress::ScriptHash(*data));
                }
                // The receiver's typecode selects format 0. A receiver of a scheme that
                // consensus doesn't define has no lock, so no coinbase can pay it and it is
                // skipped like an unknown receiver.
                unified::Receiver::PqTransparent(receiver) => {
                    pq_transparent =
                        PqParameters::from_header(0, receiver.scheme().byte()).map(|parameters| {
                            PqLock {
                                parameters,
                                commitment: *receiver.commitment(),
                            }
                        });
                }
                // Skip unknown and feature-gated receivers (such as
                // `PQHybridIronwood` when `zcash_address/hybrid-kem` is unified)
                // that coinbase outputs cannot pay.
                _ => {}
            }
        }

        // A Revision 0 address always holds a shielded receiver, but a Revision 2 `tu`
        // address can hold only receivers the node never pays, such as one of an unknown
        // type.
        if orchard.is_none()
            && sapling.is_none()
            && transparent.is_none()
            && pq_transparent.is_none()
        {
            return Err("Unified miner address has no receiver the node can pay".into());
        }

        Ok(Self::Unified {
            orchard,
            sapling,
            transparent,
            pq_transparent,
        })
    }

    fn try_from_transparent_p2pkh(
        _net: NetworkType,
        data: [u8; 20],
    ) -> Result<Self, ConversionError<Self::Error>> {
        Ok(Self::Transparent(TransparentAddress::PublicKeyHash(data)))
    }

    fn try_from_transparent_p2sh(
        _net: NetworkType,
        data: [u8; 20],
    ) -> Result<Self, ConversionError<Self::Error>> {
        Ok(Self::Transparent(TransparentAddress::ScriptHash(data)))
    }

    fn try_from_tex(
        _net: NetworkType,
        data: [u8; 20],
    ) -> Result<Self, ConversionError<Self::Error>> {
        Ok(Self::Tex(data))
    }
}

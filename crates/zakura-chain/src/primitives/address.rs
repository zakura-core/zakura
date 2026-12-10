//! `zcash_address` conversion to `zakura_chain` address types.
//!
//! Usage: <https://docs.rs/zcash_address/0.2.0/zcash_address/trait.TryFromAddress.html#examples>

use zcash_address::unified::{self, Container};
use zcash_protocol::consensus::NetworkType;

use crate::{parameters::NetworkKind, transparent, BoxError};

/// Zcash address variants
pub enum Address {
    /// Transparent address
    Transparent(transparent::Address),

    /// Sapling address
    Sapling {
        /// Address' network kind
        network: NetworkKind,

        /// Sapling address
        address: sapling_crypto::PaymentAddress,
    },

    /// Unified address
    Unified {
        /// Address' network kind
        network: NetworkKind,

        /// Unified address
        unified_address: zcash_address::unified::Address,

        /// Orchard address
        orchard: Option<orchard::Address>,

        /// Sapling address
        sapling: Option<sapling_crypto::PaymentAddress>,

        /// Transparent address
        transparent: Option<transparent::Address>,
    },
}

impl zcash_address::TryFromAddress for Address {
    // TODO: crate::serialization::SerializationError
    type Error = BoxError;

    fn try_from_transparent_p2pkh(
        network: NetworkType,
        data: [u8; 20],
    ) -> Result<Self, zcash_address::ConversionError<Self::Error>> {
        Ok(Self::Transparent(transparent::Address::from_pub_key_hash(
            network.into(),
            data,
        )))
    }

    fn try_from_transparent_p2sh(
        network: NetworkType,
        data: [u8; 20],
    ) -> Result<Self, zcash_address::ConversionError<Self::Error>> {
        Ok(Self::Transparent(transparent::Address::from_script_hash(
            network.into(),
            data,
        )))
    }

    fn try_from_sapling(
        network: NetworkType,
        data: [u8; 43],
    ) -> Result<Self, zcash_address::ConversionError<Self::Error>> {
        let network = network.into();
        sapling_crypto::PaymentAddress::from_bytes(&data)
            .map(|address| Self::Sapling { address, network })
            .ok_or_else(|| BoxError::from("not a valid sapling address").into())
    }

    /// Converts a Unified Address that Common's decoder has accepted.
    ///
    /// The decoder enforces the container rules of [ZIP 316] and of the draft PQ
    /// transparent ZIP (zcash/zips#1518), so this conversion does not repeat them: item
    /// order and duplicates, the typecodes each revision defines (Revision 0 has no PQ
    /// receiver), the receivers forbidden beside a PQ receiver (P2PKH, P2SH and Sapling),
    /// MUST-understand metadata, and the BIP 350 case and padding rules of Revision 2
    /// strings. This conversion checks only what the decoder leaves to the Consumer: the
    /// bytes of each receiver the node uses.
    ///
    /// [ZIP 316]: https://zips.z.cash/zip-0316
    fn try_from_unified(
        network: NetworkType,
        unified_address: zcash_address::unified::Address,
    ) -> Result<Self, zcash_address::ConversionError<Self::Error>> {
        let network = network.into();
        let mut orchard = None;
        let mut sapling = None;
        let mut transparent = None;

        for receiver in unified_address.items().into_iter() {
            match receiver {
                unified::Receiver::Orchard(data) => {
                    orchard = orchard::Address::from_raw_address_bytes(&data).into();
                    // ZIP 316: Consumers MUST reject Unified Addresses/Viewing Keys in
                    // which any constituent Item does not meet the validation
                    // requirements of its encoding.
                    if orchard.is_none() {
                        return Err(BoxError::from(
                            "Unified Address contains an invalid Orchard receiver.",
                        )
                        .into());
                    }
                }
                unified::Receiver::Sapling(data) => {
                    sapling = sapling_crypto::PaymentAddress::from_bytes(&data);
                    // ZIP 316: Consumers MUST reject Unified Addresses/Viewing Keys in
                    // which any constituent Item does not meet the validation
                    // requirements of its encoding.
                    if sapling.is_none() {
                        return Err(BoxError::from(
                            "Unified Address contains an invalid Sapling receiver",
                        )
                        .into());
                    }
                }
                unified::Receiver::P2pkh(data) => {
                    transparent = Some(transparent::Address::from_pub_key_hash(network, data));
                }
                unified::Receiver::P2sh(data) => {
                    transparent = Some(transparent::Address::from_script_hash(network, data));
                }
                unified::Receiver::PqTransparent(_) => {
                    // A post-quantum receiver is a valid part of an address, so the address
                    // is not rejected for carrying one. The node keeps no destination for
                    // it: it has nowhere to put a 32-byte commitment (every variant of the
                    // transparent address type is a 20-byte hash), and it never pays one.
                    // The node cannot build an output to a PQ receiver, and such an output
                    // is invalid before PQ activation.
                }
                unified::Receiver::Unknown { .. } => {
                    // ZIP 316: Consumers MUST ignore constituent Items with Typecodes they
                    // do not recognise. A receiver that a later upgrade defines, such as
                    // one for a PQ shielded pool, therefore leaves the address valid, also
                    // beside a PQ receiver.
                }
            }
        }

        Ok(Self::Unified {
            network,
            unified_address,
            orchard,
            sapling,
            transparent,
        })
    }

    fn try_from_tex(
        network: NetworkType,
        data: [u8; 20],
    ) -> Result<Self, zcash_address::ConversionError<Self::Error>> {
        Ok(Self::Transparent(transparent::Address::from_tex(
            network.into(),
            data,
        )))
    }
}

impl Address {
    /// Returns the network for the address.
    pub fn network(&self) -> NetworkKind {
        match &self {
            Self::Transparent(address) => address.network_kind(),
            Self::Sapling { network, .. } | Self::Unified { network, .. } => *network,
        }
    }

    /// Returns true if the address is PayToScriptHash
    /// Returns false if the address is PayToPublicKeyHash or shielded.
    pub fn is_script_hash(&self) -> bool {
        match &self {
            Self::Transparent(address) => address.is_script_hash(),
            Self::Sapling { .. } | Self::Unified { .. } => false,
        }
    }

    /// Returns true if address is of the [`Address::Transparent`] variant.
    /// Returns false if otherwise.
    pub fn is_transparent(&self) -> bool {
        matches!(self, Self::Transparent(_))
    }

    /// Returns the payment address for transparent or sapling addresses.
    pub fn payment_address(&self) -> Option<String> {
        use zcash_address::{ToAddress, ZcashAddress};

        match &self {
            Self::Transparent(address) => Some(address.to_string()),
            Self::Sapling { address, network } => {
                let data = address.to_bytes();
                let address = ZcashAddress::from_sapling(network.into(), data);
                Some(address.encode())
            }
            Self::Unified { .. } => None,
        }
    }
}

impl From<NetworkType> for NetworkKind {
    fn from(network: NetworkType) -> Self {
        match network {
            NetworkType::Main => NetworkKind::Mainnet,
            NetworkType::Test => NetworkKind::Testnet,
            NetworkType::Regtest => NetworkKind::Regtest,
        }
    }
}

impl From<NetworkKind> for NetworkType {
    fn from(network: NetworkKind) -> Self {
        match network {
            NetworkKind::Mainnet => NetworkType::Main,
            NetworkKind::Testnet => NetworkType::Test,
            NetworkKind::Regtest => NetworkType::Regtest,
        }
    }
}

impl From<&NetworkKind> for NetworkType {
    fn from(network: &NetworkKind) -> Self {
        (*network).into()
    }
}

#[cfg(test)]
mod tests {
    use zcash_address::{
        unified::{self, Container, Encoding as _},
        ZcashAddress,
    };
    use zcash_protocol::consensus::NetworkType;

    use super::Address;
    use crate::{parameters::NetworkKind, transparent};

    /// The Orchard-only Revision 0 address of the ZIP 316 test vectors.
    const ORCHARD_ADDRESS: &str = "u10c5q7qkhu6f0ktaz7jqu4sfsujg0gpsglzudmy982mku7t0uma52jmsaz8h24a3wa7p0jwtsjqt8shpg25cvyexzlsw3jtdz4v6w70lv";

    fn orchard_receiver() -> unified::Receiver {
        let (_, _, address) =
            unified::Address::decode(ORCHARD_ADDRESS).expect("the ZIP 316 test vector decodes");
        address.items().remove(0)
    }

    fn pq_receiver() -> unified::Receiver {
        unified::Receiver::PqTransparent(unified::PqReceiver::new(
            unified::PqScheme::Bonsai,
            [0x5a; 32],
        ))
    }

    fn unknown_receiver(typecode: u32) -> unified::Receiver {
        unified::Receiver::Unknown {
            typecode,
            data: vec![0x11; 32],
        }
    }

    /// Encodes `receivers` as a Mainnet Revision 2 address under Common's Consumer rules
    /// (which allow an unknown receiver beside a PQ receiver) and converts the string.
    fn convert_r2(receivers: Vec<unified::Receiver>) -> Result<Address, String> {
        let encoded = unified::Address::try_from_decoded_items(
            unified::Revision::R2,
            receivers.into_iter().map(unified::Uitem::Data).collect(),
        )
        .map_err(|error| format!("Common refused the container: {error}"))?
        .encode(&NetworkType::Main);
        convert(&encoded)
    }

    fn convert(encoded: &str) -> Result<Address, String> {
        encoded
            .parse::<ZcashAddress>()
            .map_err(|error| error.to_string())?
            .convert::<Address>()
            .map_err(|error| error.to_string())
    }

    /// ZIP 316 requires a Consumer to ignore receivers it does not recognise. A Revision 2
    /// address that holds unknown receivers beside a PQ receiver, beside Orchard and a PQ
    /// receiver, or beside a transparent receiver converts, and keeps its known receivers.
    #[test]
    fn unknown_receivers_are_ignored() {
        let Address::Unified {
            orchard: expected_orchard,
            ..
        } = convert(ORCHARD_ADDRESS).expect("the ZIP 316 test vector converts")
        else {
            unreachable!("a Unified Address converts to Address::Unified");
        };

        for typecode in [0x05, 0x06, 0xbf, 0xfd, 0xfffa, 0x0200_0000] {
            for (receivers, has_orchard) in [
                (vec![pq_receiver(), unknown_receiver(typecode)], false),
                (
                    vec![
                        orchard_receiver(),
                        pq_receiver(),
                        unknown_receiver(typecode),
                    ],
                    true,
                ),
            ] {
                let address = convert_r2(receivers)
                    .unwrap_or_else(|error| panic!("typecode {typecode:#x}: {error}"));
                let Address::Unified {
                    network,
                    orchard,
                    sapling,
                    transparent,
                    ..
                } = address
                else {
                    panic!("typecode {typecode:#x}: not converted to Address::Unified");
                };
                assert_eq!(network, NetworkKind::Mainnet);
                assert_eq!(orchard.is_some(), has_orchard, "typecode {typecode:#x}");
                if has_orchard {
                    assert_eq!(orchard, expected_orchard, "typecode {typecode:#x}");
                }
                assert!(sapling.is_none() && transparent.is_none());
            }
        }

        // Without a PQ receiver, the same rule keeps a transparent receiver.
        let address = convert_r2(vec![
            unified::Receiver::P2pkh([0x7e; 20]),
            unknown_receiver(0x05),
        ])
        .expect("an unknown receiver beside P2PKH is ignored");
        let Address::Unified { transparent, .. } = address else {
            unreachable!("a Unified Address converts to Address::Unified");
        };
        assert_eq!(
            transparent,
            Some(transparent::Address::from_pub_key_hash(
                NetworkKind::Mainnet,
                [0x7e; 20]
            ))
        );
    }

    /// The conversion relies on Common's decoder for the container rules: P2PKH, P2SH and
    /// Sapling stay forbidden beside a PQ receiver, also when an unknown receiver is present.
    #[test]
    fn forbidden_companions_of_a_pq_receiver_are_rejected() {
        let mut sapling = [0u8; 43];
        sapling[..11].copy_from_slice(&[0x11; 11]);
        for forbidden in [
            unified::Receiver::P2pkh([0x7e; 20]),
            unified::Receiver::P2sh([0x7e; 20]),
            unified::Receiver::Sapling(sapling),
        ] {
            assert!(
                convert_r2(vec![
                    forbidden.clone(),
                    pq_receiver(),
                    unknown_receiver(0x05)
                ])
                .is_err(),
                "{forbidden:?} beside a PQ receiver must be rejected",
            );
        }
    }
}

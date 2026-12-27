//! Frozen NU8 transactions from the 8.0.0-alpha.8 builder. Each is an independent
//! case, so the same outpoint can occur in several cases. The expected answers
//! come from Zakura before the V7 pool refactor (a1a7300).
//!
//! The three transparent transfers spend the same P2PKH coin. The mixed transfer
//! uses the two P2PKH and two individual Bonsai inputs of the consensus tests'
//! BuiltSpend. The other payments use their Sapling and Orchard spend and
//! Ironwood shielding builders, with real Sapling parameters in place of the
//! signature-only test prover. The height 13 coinbase uses the ZIP 248 test
//! subsidy. No proving parameters or signing keys are needed for replay.
//!
//! Keep these bytes fixed across dependency upgrades. A fresh proof or signature
//! can change the authorization commitment even for the same payment.

/// P2PKH script shared by the spent legacy coins.
pub const SCRIPT: [u8; 25] = *include_bytes!("nu8/p2pkh.script");
/// Script commitment shared by the two spent Bonsai coins.
pub const COMMITMENT: [u8; 32] = *include_bytes!("nu8/bonsai.commitment");

/// A transaction and its expected results. Digests use internal byte order.
pub struct Vector {
    /// Descriptive name for failures.
    pub name: &'static str,
    /// Complete signed encoding (unsigned for coinbase).
    pub bytes: &'static [u8],
    /// Legacy coin values in input order, in zatoshis.
    pub amounts: &'static [u64],
    /// Individual Bonsai coin values in input order, in zatoshis.
    pub pq_amounts: &'static [u64],
    /// Miner fee in zatoshis, absent for coinbase.
    pub fee: Option<u64>,
    /// Transaction identifier.
    pub txid: &'static str,
    /// Commitment to the authorizing data.
    pub auth: &'static str,
    /// Nonzero V7 changes in wire order, keyed by bundle type and variant.
    pub deltas: &'static [((u32, u32), i64)],
    /// Signature digests labelled by legacy input (t), PQ input (p), or
    /// shielded pool (s) and spend index or binding signature (b).
    pub sighashes: &'static [(&'static str, &'static str)],
}

/// Independent payments and a coinbase for the NU8 branch.
pub const VECTORS: &[Vector] = &[
    Vector {
        name: "v5",
        bytes: include_bytes!("nu8/v5.bin"),
        amounts: &[100_000],
        pq_amounts: &[],
        fee: Some(10_000),
        txid: "3b6222a7cf6e2b436792f89c583a4cb533e0ea81d38ce5825d812383f76c7539",
        auth: "eb73fb516bf5983fb135e9180a3e7ec79d46754c65371bd82fd8e11d311f31c2",
        deltas: &[],
        sighashes: &[(
            "t 0",
            "7cf9965fe5a0c13c4e3b9df3bd239aa460f922d6373619024da534dcb4609534",
        )],
    },
    Vector {
        name: "v6",
        bytes: include_bytes!("nu8/v6.bin"),
        amounts: &[100_000],
        pq_amounts: &[],
        fee: Some(10_000),
        txid: "f71e8d85f2acab37057211d171258f15211450d1668f6360a88c2e42d4274a73",
        auth: "2250b9e785f3f90c8a23a7435bc4895f641cc4a86c3501a375aec6cd8294ee6b",
        deltas: &[],
        sighashes: &[(
            "t 0",
            "d1690385adbfb62910e7dffad5ea67f78bea5c1fd42fa0a67c302ba2fb498898",
        )],
    },
    Vector {
        name: "v7",
        bytes: include_bytes!("nu8/v7.bin"),
        amounts: &[100_000],
        pq_amounts: &[],
        fee: Some(10_000),
        txid: "34c35d8c82a430de358e4d8f47a7273b4fb962224153ea5e5c079f5c7607036b",
        auth: "7026c0406678d795acf85e10a7788539cbd91d2c36c78ea03fd933892296937e",
        deltas: &[((0, 0), 10_000), ((5, 0), -10_000)],
        sighashes: &[(
            "t 0",
            "a492a0cfacc2c1cd8907f9fe974be9bd19b7b548fee3568f5bd5916d4d7e067a",
        )],
    },
    Vector {
        name: "mixed",
        bytes: include_bytes!("nu8/mixed.bin"),
        amounts: &[3_000_000, 2_000_000],
        pq_amounts: &[5_000_000, 4_000_000],
        fee: Some(110_000),
        txid: "c17b47bb16b9e921261d87684a78dee71507c90d1508258fe79decf19efe9c7c",
        auth: "edce498eb38c427894d8d2a4503101b7b6d0c751655fefc4028e5ecbe7ea52eb",
        deltas: &[((0, 0), 110_000), ((5, 0), -110_000)],
        sighashes: &[
            (
                "t 0",
                "235e0b9bed175bb6e56a390c0b566c3ca9155ca7cafab3b836144e44c96319e9",
            ),
            (
                "t 1",
                "8254b2e7877f5d7212dc66bff09080b5b258024a3b1a38057b8d4de1bdd325de",
            ),
            (
                "p 0",
                "31cc891cba575465946695272502da292dda0a20175a255fc6af65b2c0b2689f",
            ),
            (
                "p 1",
                "38f7f08f749710fd95a7bafcf4d089c7f10220ab496dc63036b03215133f9ec1",
            ),
        ],
    },
    Vector {
        name: "sapling",
        bytes: include_bytes!("nu8/sapling.bin"),
        amounts: &[],
        pq_amounts: &[],
        fee: Some(15_000),
        txid: "2458259ee1ca90e614d1a14dace0cc81eb4aa34fd1c6f3091b0eb6e907399edb",
        auth: "f0b2228398873845090e5bc76ec1ee2f0b605d11a1056ac05fb03a4a3ccdeedf",
        deltas: &[((0, 0), -55_000), ((2, 0), 70_000), ((5, 0), -15_000)],
        sighashes: &[
            (
                "s 2 0",
                "97cfca8ff207b7bf4e45215b37dc701ab130763a96ab66e7ba291f63b4c0955c",
            ),
            (
                "s 2 1",
                "4ba4a69490420713927f070eb667c8aee4304324ac814dec508022777876142b",
            ),
            (
                "s 2 b",
                "f9f78a9789a8e5fdfb8b1e1d763615785186ffacc280a8486a1de5580b968a9b",
            ),
        ],
    },
    Vector {
        name: "orchard",
        bytes: include_bytes!("nu8/orchard.bin"),
        amounts: &[],
        pq_amounts: &[],
        fee: Some(15_000),
        txid: "8681f3813b914c59171543761833b1e14a4b5938405f8b9b233ce18e63ee88df",
        auth: "88fe29c1646d6363f01b586d8538f40f0cc469bfc8c067daede4cc719a8d4be1",
        deltas: &[((0, 0), -85_000), ((3, 0), 100_000), ((5, 0), -15_000)],
        sighashes: &[
            (
                "s 3 0",
                "e93ce147853ef863b3d4657e1f5b289edd44039330be72f836452c3c21c14734",
            ),
            (
                "s 3 1",
                "7dc2a168c04fc3bbf9785b44609a7d3893cd51a28e7f735e23c97ed4b3201178",
            ),
            (
                "s 3 b",
                "bcf996036b8ac4b2b6d40745c77234aeedc59a28610913096556ff86909e9917",
            ),
        ],
    },
    Vector {
        name: "ironwood",
        bytes: include_bytes!("nu8/ironwood.bin"),
        amounts: &[100_000],
        pq_amounts: &[],
        fee: Some(15_000),
        txid: "40138b5045a2d3bcdaab8df19386d9e29ca93ee81b5c88502be156f441ce8dad",
        auth: "333273105f513128c89aa7569c7bd691d2cad437bd109ccfeb2b41b7345781b4",
        deltas: &[((0, 0), 100_000), ((4, 0), -85_000), ((5, 0), -15_000)],
        sighashes: &[
            (
                "t 0",
                "dfc1998caa02dd02c68c28344b4fc44ccea7297cac386ec46a5678befe95045b",
            ),
            (
                "s 4 0",
                "583613ca3220eb6cc95432b1384a8d8321e20ce543fb711fd966ea0aff55027b",
            ),
            (
                "s 4 1",
                "d2907c9a995868ebc57a6aae7ce49595c4645f60303595679265b67369f9b7b1",
            ),
            (
                "s 4 b",
                "10ab0a242141d2712741cf07aa259b354616e1e35bed9496f8e8e368d7ea7d3c",
            ),
        ],
    },
    Vector {
        name: "coinbase",
        bytes: include_bytes!("nu8/coinbase.bin"),
        amounts: &[],
        pq_amounts: &[],
        fee: None,
        txid: "e202fa6c58124af04d1ec520e8612cf40e26fba1fe03a49e6e0ee8208881a013",
        auth: "a5891b683e8e0a1d1ace1b32fda78f7e99d343d5fe9f26cb8489fbe18a0e2291",
        deltas: &[((0, 0), -100), ((1, 0), 100)],
        sighashes: &[],
    },
];

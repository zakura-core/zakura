//! Tests for the roots of sections and for their encoding.

use zakura_chain::{
    parameters::Network,
    recovery_tree::{Ironwood, Orchard, Sapling, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH},
};

use super::{super::PoolBuild, *};

/// The number of notes in a tree, its root, and the roots of its sections of four notes.
type Vector = (usize, &'static str, &'static [&'static str]);

/// Checks the sections of a tree against [`Vector`]s that were computed with Python's `hashlib`.
///
/// Each leaf repeats the 4 bytes of its position.
fn check_vectors<P, const DEPTH: u8, const LEN: usize>(vectors: &[Vector])
where
    P: RecoveryPool<Leaf = [u8; LEN]>,
{
    let level = RecoverySectionLevel::try_from(2).expect("the level is supported");
    let last = Height(9);

    for (notes, root, section_roots) in vectors {
        let leaves: Vec<[u8; LEN]> = (0..*notes)
            .map(|position| {
                let position = u32::try_from(position).expect("the vectors have few leaves");
                std::array::from_fn(|index| position.to_le_bytes()[index % 4])
            })
            .collect();

        // One block has every note up to the split, and the last block has the rest.
        for split in 0..=*notes {
            let mut build = PoolBuild::<P, DEPTH>::new(&Network::Mainnet, None, Default::default());
            let (first, rest) = leaves.split_at(split);
            build
                .append_leaves(Height(8), first, Some(level))
                .expect("the leaves fit");
            build
                .append_leaves(last, rest, Some(level))
                .expect("the leaves fit");

            let expected: Vec<_> = section_roots
                .iter()
                .enumerate()
                .map(|(index, root)| RecoverySectionRoot {
                    root: <[u8; 32]>::from_hex(root).expect("the vector is a hash"),
                    end_height: if 4 * (index + 1) <= split {
                        Height(8)
                    } else {
                        last
                    },
                })
                .collect();
            let sections: Vec<_> = build.sections(level, last).collect();
            assert_eq!(
                sections, expected,
                "{notes} notes, {split} in the first block"
            );

            let sections_root = root_of_sections::<P, DEPTH>(level, sections);
            assert_eq!(sections_root.map(hex::encode).as_deref(), Some(*root));
        }
    }
}

#[test]
fn sapling_sections_match_vectors() {
    check_vectors::<Sapling, CLOSED_POOL_DEPTH, _>(&[
        (
            1,
            "af4b21ed9e276a89f4ec2034104ca0acb26a5ab949ae8212553c972d7828c128",
            &["c8430b8cad7bfa7f46aaa1636dadc3bee998a5ffc57877b31bda22deeeb41fd9"],
        ),
        (
            2,
            "894dd7025a14072aad225fc31f3569029fa39ee3fbedd4df3f394aa300275e78",
            &["838a4b3fa91cee8526a4d1568ed8f95a61383c62c2f8ba9ca6693447955c8308"],
        ),
        (
            3,
            "6a7763c9390e31131db60f6cb63d172f15c4abc0c41a980544fe2b762294b3c8",
            &["e74c2dd55707f67472d7673c1267f95d33d5f495fa6f9cb65745d8657c620520"],
        ),
        (
            5,
            "b96cb6389213991b796ec9da97f87f961c7bc849e868c0dc9657605aa71faf6d",
            &[
                "c450691bcc3b209d246727a8854b0758200d9bb496020ff85dfab2f15c5fc240",
                "2f612c0b6fd496dac37a984ca2645409850adc536fc4ff69656c25224121e032",
            ],
        ),
        (
            8,
            "6c55490f8133e4f7152f587b78b75efae1ee4ea2df1092cbedaeaa460687b7a2",
            &[
                "c450691bcc3b209d246727a8854b0758200d9bb496020ff85dfab2f15c5fc240",
                "e68a2c56f84f2fbd9c71d479bff492af9e067e3f51625b420f09246dafbd33e2",
            ],
        ),
        (
            13,
            "b16f3f8fe1fafe2ab55730cb7c3a670f78e2682da55bd51642d2ec4180b17625",
            &[
                "c450691bcc3b209d246727a8854b0758200d9bb496020ff85dfab2f15c5fc240",
                "e68a2c56f84f2fbd9c71d479bff492af9e067e3f51625b420f09246dafbd33e2",
                "5984e6669d84c4b87d67d0e490fc661ee0f6ef44fde34b3b415a78013e7edcd3",
                "baf297ae36496549f6d6e6234b2bcc373cbecff1221abe6ee4f650dd2d29fcae",
            ],
        ),
    ]);
}

#[test]
fn orchard_sections_match_vectors() {
    check_vectors::<Orchard, CLOSED_POOL_DEPTH, _>(&[
        (
            1,
            "18a0aba6fe6cb738a40ce2d2a209444ff0016078f637436d270f6e3cd9b82895",
            &["2bf8b2fca2fe290f5a17e8a36de1cfc8f7eff7414ddc77822ff5c3b1bd0072be"],
        ),
        (
            2,
            "a55b6eabf26e364b002fed30b251e00a586f9531767e3befa181a7158b2c4a3c",
            &["531919cf200afad7a8992011a06d693807524ffb6cadafac61c37f9954ccfc66"],
        ),
        (
            3,
            "810fe8be48226e5321e4d1686e98d829d5f6911a507e85e0d201ba935517cb69",
            &["5a7b9c2773d92514743c68e9e53691e082984a924fb3af0af476f0d5dfccb143"],
        ),
        (
            5,
            "2da5ee690f53ca5dc1995c7d28abd0a49c792acdd5c532ec821d500881d3bda5",
            &[
                "9733bf61f828c4d014e855be020932ef2e66a55bf8834031579e20d44ffa9005",
                "a9e7a44d347af678e9fc5bf05f60f67fa632aaf4baf6d53e9a64ab4b9cb4854e",
            ],
        ),
        (
            8,
            "de2602ac58cef2d4c3952d1ef50324eb3ecae0c010de233c3b41563717066eaa",
            &[
                "9733bf61f828c4d014e855be020932ef2e66a55bf8834031579e20d44ffa9005",
                "90a3dba1f873fb93711ac810084adc2473798193f9460b7997efb4b6564d487b",
            ],
        ),
        (
            13,
            "444466b072986106297845910519b487446ac67c8109ef4d1cb499c3501923f6",
            &[
                "9733bf61f828c4d014e855be020932ef2e66a55bf8834031579e20d44ffa9005",
                "90a3dba1f873fb93711ac810084adc2473798193f9460b7997efb4b6564d487b",
                "6d7734f233dba97665c31114c5bac38fb44d7f2025d44a73677d105a20f721d5",
                "7e78eb93b57de9d3c4b895221882f92da397eeb4a4b6784f52e793cf9be522d0",
            ],
        ),
    ]);
}

#[test]
fn ironwood_sections_match_vectors() {
    check_vectors::<Ironwood, IRONWOOD_DEPTH, _>(&[
        (
            1,
            "8045ab19549263ba9a2222be924de4271d57e00eedec4069572437acbe621bcb",
            &["145860e007d37376467cb0b97eeed3d18273ad1ddb25c241fe223a0b09fa9ff5"],
        ),
        (
            2,
            "318ca55889b163aafb6d8cc1824fa08cc2096e388d9b96d06c615d47443b34b0",
            &["5507855503e79a17071e2124470ecd1ec58aac2327c5530b5519909eda1ed02b"],
        ),
        (
            3,
            "ebe002825faa7a6a3855474722fa169c245490175cab1380e4bb5503edd66607",
            &["28b77d1ee6f396562e6e3f1e462a3e0e66d8156f836e3d538b06c4fdb011aded"],
        ),
        (
            5,
            "3c3cc9c908e1d9609c6342ef2b62c803c8b788dd38dba506634147291b743e98",
            &[
                "17d8bd5972a60c3012844880d9cabf86645509ec4aa74ec71474c1879b62fdf5",
                "f5316b2c5ab34deb871545a969d7c4c33ad36bba4ea148cdfbffb57f6ec9a5b5",
            ],
        ),
        (
            8,
            "bf662f940a9b67649eefb3c94d880f82b871c73abeb0c41992701ad71b0d261b",
            &[
                "17d8bd5972a60c3012844880d9cabf86645509ec4aa74ec71474c1879b62fdf5",
                "a68af7faa6f335970bc291dde18c7014c6244bb3ff351a6316ab6323489b37d7",
            ],
        ),
        (
            13,
            "83f856791d4ea6a8bc4a71c39a7b57feb8f4bdfc928eccda7150e6752c197653",
            &[
                "17d8bd5972a60c3012844880d9cabf86645509ec4aa74ec71474c1879b62fdf5",
                "a68af7faa6f335970bc291dde18c7014c6244bb3ff351a6316ab6323489b37d7",
                "b9a89d6f90d5ea0eb320ca998075fe0dc6ddadf19d476e0071ab8e67c8e50f6a",
                "022d1ca27bee349552686f783375fd0dbf9a178d3b66902434d4ce72cd891aa6",
            ],
        ),
    ]);
}

/// A section of the size that wallets expect ends after exactly 65,536 notes.
#[test]
fn production_section_has_65536_notes() {
    let level = RecoverySectionLevel::PRODUCTION;
    let mut build =
        PoolBuild::<Ironwood, IRONWOOD_DEPTH>::new(&Network::Mainnet, None, Default::default());

    for (height, notes, full_sections) in [(1, 65_535, 0), (2, 1, 1), (3, 65_537, 2)] {
        build
            .append_leaves(Height(height), &vec![[7; 64]; notes], Some(level))
            .expect("the leaves fit");
        assert_eq!(build.full_sections.len(), full_sections);
    }

    let sections: Vec<_> = build.sections(level, Height(4)).collect();
    let ends: Vec<_> = sections
        .iter()
        .map(|section| section.end_height.0)
        .collect();
    assert_eq!(ends, [2, 3, 4]);
    assert_eq!(
        root_of_sections::<Ironwood, IRONWOOD_DEPTH>(level, sections),
        build.tree.root().map(|root| root.to_bytes())
    );
}

/// The vectors in the specification for sections of the size that wallets expect.
#[test]
fn production_sections_match_specification_vectors() {
    let level = RecoverySectionLevel::PRODUCTION;
    let leaves: Vec<_> = (0..65_537_u32)
        .map(|position| std::array::from_fn(|index| position.to_le_bytes()[index % 4]))
        .collect();
    let mut build =
        PoolBuild::<Ironwood, IRONWOOD_DEPTH>::new(&Network::Mainnet, None, Default::default());
    build
        .append_leaves(Height(1), &leaves, Some(level))
        .expect("the leaves fit");

    let roots: Vec<_> = build
        .sections(level, Height(1))
        .map(|section| hex::encode(section.root))
        .collect();
    assert_eq!(
        roots,
        [
            "053f379a457d5b1a1652cff4e1b5d118c217e21ce9da1c7ffb511abeeeb7478a",
            "3a506d1a4f71bbda822d4c54f63d27fc4a9a9f1ebcf3558115c5db5f5d12f44b",
        ]
    );
    assert_eq!(
        build.tree.root().map(|root| hex::encode(root.to_bytes())),
        Some("2d8498e4a343daf2f0f932436584f516b2de0df5580b2ba0a1531a586b3146d8".to_owned())
    );
}

/// The bytes of a file with one pool, written out by hand.
#[test]
fn file_has_the_specified_bytes() {
    let level = RecoverySectionLevel::try_from(2).expect("the level is supported");
    let section = |byte, height| RecoverySectionRoot {
        root: [byte; 32],
        end_height: Height(height),
    };
    let pool = PoolSections {
        pool: ShieldedPool::Orchard,
        height: Height(0x0102_0304),
        hash: block::Hash([5; 32]),
        notes: 7,
        root: [6; 32],
        sections: vec![section(8, 9), section(10, 0x0102_0304)],
    };

    let expected = [
        &b"ZRSR\x01\x07Testnet\x02\x01O\x04\x03\x02\x01"[..],
        &[5; 32],
        &[7, 0, 0, 0, 0, 0, 0, 0],
        &[6; 32],
        &[2, 0, 0, 0],
        &[8; 32],
        &[9, 0, 0, 0],
        &[10; 32],
        &[4, 3, 2, 1],
    ]
    .concat();
    assert_eq!(encode_file("Testnet", level, &[pool]).unwrap(), expected);
    assert_eq!(
        encode_file("Testnet", level, &[]).unwrap(),
        b"ZRSR\x01\x07Testnet\x02\x00"
    );
}

#[test]
fn section_level_is_bounded() {
    for level in [0, 17, 32, u8::MAX] {
        assert_eq!(
            RecoverySectionLevel::try_from(level),
            Err(RecoverySectionLevelError(level))
        );
        serde_json::from_str::<RecoverySectionLevel>(&level.to_string())
            .expect_err("a snapshot can't have this level");
    }
    assert_eq!(
        RecoverySectionLevel::try_from(16),
        Ok(RecoverySectionLevel::PRODUCTION)
    );
}

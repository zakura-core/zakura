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
            let sections = build.sections(level, last);
            assert_eq!(
                sections, expected,
                "{notes} notes, {split} in the first block"
            );

            let sections_root = root_of_sections::<P, DEPTH>(level, &sections);
            assert_eq!(sections_root.map(hex::encode).as_deref(), Some(*root));
        }
    }
}

#[test]
fn sapling_sections_match_vectors() {
    check_vectors::<Sapling, CLOSED_POOL_DEPTH, _>(&[
        (
            1,
            "4377275f12d0bd99c0d7664712b8be483ad1b84df858cd18b91bae7e3855d285",
            &["45bb3f7082e40fccd9d5d50b9e79667a51984be58ce6cd9e0b57e65d0261cc32"],
        ),
        (
            2,
            "db0500696605c3e077346660213bf5ae67b68c5a651ad6a44d3160d748b31bec",
            &["755be8bac9ebd6beba91b4607f9592c28d8b5f3101d4787f39d1a20e4c8769cd"],
        ),
        (
            3,
            "608f5e4c7c4ecea98e684bd41d57176ff06c937f4211edc77559cfbb0463dddc",
            &["ac9746b759fdd6694d7a47917b29a87c954d1e4cb4dbf8d6f11ba93818838eb0"],
        ),
        (
            5,
            "201f88c51a91033b46f5c16c8690e6b93d9186577fc466d5e7c426fb064670b2",
            &[
                "beff3d68771c7a9581e1508b146c13cf6c340ab46dbedfcf6a4cacb381d3f1fb",
                "8d1130eb44ec384b6c11a9ef9c4261030d2ea85c015e633920d75e6730f23038",
            ],
        ),
        (
            8,
            "3f99a10b86ad6d3ca8c6acfe5f734dff669a9939141ea4b1322530201f22ec7e",
            &[
                "beff3d68771c7a9581e1508b146c13cf6c340ab46dbedfcf6a4cacb381d3f1fb",
                "5fe550663b06197efc96862a9afa68e843afeb461398d58bea2f00a2c1baa872",
            ],
        ),
        (
            13,
            "0e78ee4ecdbf798aaf848a7c735fde1c1601ba4dd37cef1aca37e6adf9344f6d",
            &[
                "beff3d68771c7a9581e1508b146c13cf6c340ab46dbedfcf6a4cacb381d3f1fb",
                "5fe550663b06197efc96862a9afa68e843afeb461398d58bea2f00a2c1baa872",
                "1ad0fa8e506eb193d9b72a865e5b37edfa4e1b5b4cb58ffce5be400f154f15de",
                "24448ea4a79834e3074e61d245ef56a9e3da47bf0380d5c6ea6cc3d97d94a8a4",
            ],
        ),
    ]);
}

#[test]
fn orchard_sections_match_vectors() {
    check_vectors::<Orchard, CLOSED_POOL_DEPTH, _>(&[
        (
            1,
            "2fdf2bb3a62c1ae9e593684c736c1fdd61224af26bdf6af3c9ce105dfdd6fbcc",
            &["578328efb0842c9ca259e943c38393f72fb2de9194182adbb7e2cac8cd1b093c"],
        ),
        (
            2,
            "8844c4e2aa2ca35bbcc0c3094ea0df75ad24b9e257c233911c16f440d1c4de42",
            &["6d5dbc08d8725eaafeca7df3f02088fe62dcd1ebede4acf6a91932b78b7abc83"],
        ),
        (
            3,
            "5d89fb24faa175cf8e3ee6e0c7c1a2583428edc2f3363b2c0a57cdf83c21ef95",
            &["5272a149414c0da33a6360bd7d5fa13dc32a3b85c0a1957a86ee63e53e2e7d3a"],
        ),
        (
            5,
            "c02571f4ddefd8a7d0781fa4d2cacb7b345178e968e8481a05d1cfc1ae7af8f3",
            &[
                "bd63cb7274c7e4e010198d79fe86dd44fdf0ec0119a8aa88ae40eeaa687f14e6",
                "be0b59e489a540bcacce2273762b665f1ced499eeebcce491f1a0a5abfb591ef",
            ],
        ),
        (
            8,
            "8c2ca6edcf613e187870b3a3994c924a66d4289fc8f5ea5887fb96288d02b804",
            &[
                "bd63cb7274c7e4e010198d79fe86dd44fdf0ec0119a8aa88ae40eeaa687f14e6",
                "0ec39dae2a0da1ff09f465027dd7170ed50563c656e950f55485350f77714faf",
            ],
        ),
        (
            13,
            "ada3903b061e2c5f068776748a29c323f6182005253ee0b8ceba493a7fe01f0e",
            &[
                "bd63cb7274c7e4e010198d79fe86dd44fdf0ec0119a8aa88ae40eeaa687f14e6",
                "0ec39dae2a0da1ff09f465027dd7170ed50563c656e950f55485350f77714faf",
                "44f497c656bc67bc8dc662241c4eacfe94a05a3891d8a3567157e6eab875a922",
                "b7543825d9cca064877a08fd4edd008aad2ac625fb11684434ebacb07ead00fb",
            ],
        ),
    ]);
}

#[test]
fn ironwood_sections_match_vectors() {
    check_vectors::<Ironwood, IRONWOOD_DEPTH, _>(&[
        (
            1,
            "84ff9c378b2a0340c67b93225a2333139ea4c07b74a25e4a155b32363beda504",
            &["bcac7222288c7941e4f54cfd829fb53d2097f44e2617fe2040d9e1fbde9ef076"],
        ),
        (
            2,
            "db0968fc1aeb90acfaac8c2354bb0cceedfa7470c707abc36984c7f7e55b23db",
            &["9a7c1945053ac3536f3c70f38fa7f9be5d635de963dca8b19719f6b82907ab80"],
        ),
        (
            3,
            "82e18b7a6f70276dc03454d80a2c152372bf109bb57b26fe543748223a815e82",
            &["56102653686150ca477c968166a1c964d050b37089ce6d8e7d1c985c855d78cd"],
        ),
        (
            5,
            "ea6c0e05452d82bbb2511208bc20de1df1161d806a726c55d58cec67e8a9a29e",
            &[
                "dfcd04119e75601c50f6616a4eb65b611007a92b38518a500b500f6c0a80d31f",
                "52276062d4eac3e9dfad2b0fa9ab4f8d34ae9e34cb535781e6dd471973bdb8dc",
            ],
        ),
        (
            8,
            "3bf7c3a616ca9d01ea8af04b75408b301f51213ad3810c5751a45e48ceea050e",
            &[
                "dfcd04119e75601c50f6616a4eb65b611007a92b38518a500b500f6c0a80d31f",
                "52d7e0a1071d3292007b658347881fbbaf2b925e45153441b0c7bf6295df4466",
            ],
        ),
        (
            13,
            "d7b4ecf47efa4ac71d888832bf0462f097b74b6e34cf04b290c94522b7085268",
            &[
                "dfcd04119e75601c50f6616a4eb65b611007a92b38518a500b500f6c0a80d31f",
                "52d7e0a1071d3292007b658347881fbbaf2b925e45153441b0c7bf6295df4466",
                "e63d47ac8c177d977ea9d7140f83936ee5fb2bdbb6aff1d090df16b091b1dcf2",
                "f085229aa0ea3e211e6c65094648bc4ec31c94f8b9a6620673c11903ac4f40d6",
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

    let sections = build.sections(level, Height(4));
    let ends: Vec<_> = sections
        .iter()
        .map(|section| section.end_height.0)
        .collect();
    assert_eq!(ends, [2, 3, 4]);
    assert_eq!(
        root_of_sections::<Ironwood, IRONWOOD_DEPTH>(level, &sections),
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
        .iter()
        .map(|section| hex::encode(section.root))
        .collect();
    assert_eq!(
        roots,
        [
            "ea40c3c54fc4b7d3e62ec05b12fa92442758e86e474bbeba3bb23554a7185d2e",
            "f2689c9cfc0f7d74a56a33be4a937c7b80c17867c311069c0f8d9cdfb85e5c08",
        ]
    );
    assert_eq!(
        build.tree.root().map(|root| hex::encode(root.to_bytes())),
        Some("b9e14d6b493672bba082ad11bf2a7c6c2a4b1a0e5609f8be583bdbddf6c2c523".to_owned())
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
    assert_eq!(encode_file("Testnet", level, &[pool]), expected);
    assert_eq!(
        encode_file("Testnet", level, &[]),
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

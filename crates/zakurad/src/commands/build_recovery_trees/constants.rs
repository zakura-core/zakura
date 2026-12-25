//! Writes recovery tree values as Rust source code.

use std::fmt::Write;

use zakura_chain::{
    block::Height,
    parameters::{HardcodedRecoveryTrees, Network, RecoveryFrontier, RecoveryRoot},
    shielded_pool::ShieldedPool,
};
use zakura_state::RecoveryTreeBuilder;

/// How many blocks after its height the freeze of a pool is final. This is a rule of the freeze, see
/// `docs/design/pq-recovery-trees.md`.
const BLOCKS_UNTIL_FREEZE_IS_FINAL: u32 = 1_000;

/// Returns why the chain does not show that it followed the freeze of the Sapling pool at `freeze`, if it
/// does not. The database ends at `tip`.
///
/// The network can replace a freeze height that it did not enforce. The chain then goes on with Sapling
/// spends or outputs, and the root before that height is not the final one. After the freeze is final, a
/// network upgrade can end it, so later blocks don't matter.
pub(super) fn freeze_problem(
    builder: &RecoveryTreeBuilder,
    freeze: Height,
    tip: Height,
) -> Option<String> {
    let last = freeze
        .0
        .saturating_add(BLOCKS_UNTIL_FREEZE_IS_FINAL)
        .min(tip.0);
    match builder.first_sapling_use(freeze..Height(last.saturating_add(1))) {
        Ok(None) => None,
        Ok(Some(Height(used))) => Some(format!(
            "block {used} has a Sapling spend or output, so this chain did not follow the freeze. See \
             the freeze announcement for a replacement height"
        )),
        Err(error) => Some(format!(
            "the blocks from there on can't show that the chain followed the freeze: {error}"
        )),
    }
}

/// Returns what a user has to know about the Sapling root in `values`: why there is none, or that it
/// can still change.
///
/// The pool activates at `activation`. The trees were built up to the block at `to`, from a database that
/// ends at `tip`. A root was left out if there is a `problem`, see [`freeze_problem`].
pub(super) fn sapling_note(
    values: &HardcodedRecoveryTrees,
    activation: Height,
    freeze: Option<Height>,
    to: Height,
    tip: Height,
    problem: Option<String>,
) -> Option<String> {
    let Some(Height(freeze)) = freeze else {
        return Some(
            "no final Sapling root: no height is set from which the Sapling pool is frozen".into(),
        );
    };
    if values.sapling.is_some() {
        let is_final_at = freeze.saturating_add(BLOCKS_UNTIL_FREEZE_IS_FINAL);
        return (tip.0 < is_final_at).then(|| {
            format!(
                "warning: do not release the Sapling root yet: the freeze at height {freeze} is only \
                 final at height {is_final_at}, if no block before that has a Sapling spend or output, \
                 and the database ends at height {}",
                tip.0
            )
        });
    }

    // The tree ends with the block before the freeze.
    let reason = if let Some(problem) = problem {
        problem
    } else if activation.0 >= freeze {
        "the pool has no blocks before that".into()
    } else if tip.0.saturating_add(1) < freeze {
        format!("the database ends at height {}", tip.0)
    } else {
        format!("the build ended at height {}, see --to", to.0)
    };
    Some(format!(
        "no final Sapling root: the Sapling pool is frozen from height {freeze}, but {reason}"
    ))
}

/// Returns why there is no Ironwood frontier for a build that ended with the block at `to`, if that is
/// because recovery is active on `network` by then.
pub(super) fn ironwood_note(network: &Network, to: Height) -> Option<String> {
    let blocks = network.hardcoded_recovery_tree_blocks(ShieldedPool::Ironwood)?;
    (to >= blocks.end).then(|| {
        format!(
            "no Ironwood frontier: the build ended at height {}, but recovery activates at height {}, and \
             nodes must start before that, see --to",
            to.0, blocks.end.0
        )
    })
}

/// Returns `values` as a Rust expression, for `crates/zakura-chain/src/parameters/recovery_trees.rs`.
pub(super) fn rust_source(values: &HardcodedRecoveryTrees) -> String {
    let sapling = option(values.sapling.as_ref().map(|end| root(end, "    ")));
    let orchard = option(values.orchard.as_ref().map(frontier));
    let ironwood = option(values.ironwood.as_ref().map(frontier));

    format!(
        "HardcodedRecoveryTrees {{\n    \
             construction: {:?},\n    \
             sapling: {sapling},\n    \
             orchard: {orchard},\n    \
             ironwood: {ironwood},\n\
         }}",
        values.construction
    )
}

/// Writes an optional value.
fn option(value: Option<String>) -> String {
    value.map_or("None".to_owned(), |value| format!("Some({value})"))
}

/// Writes a frontier that is a field of the outer value.
fn frontier(frontier: &RecoveryFrontier) -> String {
    let end = root(&frontier.end, "        ");
    let hashes = frontier
        .hashes
        .iter()
        .fold(String::new(), |mut text, hash| {
            writeln!(text, "            {},", bytes(hash))
                .expect("writing to a string never fails");
            text
        });

    format!(
        "RecoveryFrontier {{\n        \
             end: {end},\n        \
             hashes: Cow::Borrowed(&[\n{hashes}        \
             ]),\n    \
         }}"
    )
}

/// Writes a root. Its closing brace gets this `indent`.
fn root(end: &RecoveryRoot, indent: &str) -> String {
    let RecoveryRoot {
        height,
        hash,
        notes,
        root,
    } = end;

    format!(
        "RecoveryRoot {{\n\
         {indent}    height: Height({}),\n\
         {indent}    // Block {hash}\n\
         {indent}    hash: block::Hash({}),\n\
         {indent}    notes: {notes},\n\
         {indent}    root: {},\n\
         {indent}}}",
        height.0,
        bytes(&hash.0),
        option(root.as_ref().map(bytes)),
    )
}

/// Writes 32 bytes as an array, in the order that they are stored.
fn bytes(bytes: &[u8; 32]) -> String {
    let bytes: Vec<_> = bytes.iter().map(|byte| format!("0x{byte:02x}")).collect();
    format!("[{}]", bytes.join(", "))
}

#[cfg(test)]
mod tests {
    use zakura_chain::{block, parameters::testnet};

    use super::*;

    /// The user learns why there is no Sapling root, and when one can still change.
    #[test]
    fn a_missing_or_early_sapling_root_is_explained() {
        let _init_guard = zakura_test::init();

        let root = HardcodedRecoveryTrees {
            sapling: Some(RecoveryRoot {
                height: Height(36),
                hash: block::Hash([1; 32]),
                notes: 5,
                root: Some([2; 32]),
            }),
            ..HardcodedRecoveryTrees::NONE
        };
        let none = HardcodedRecoveryTrees::NONE;
        let freeze = Some(Height(37));

        for (values, freeze, to, tip, expected) in [
            (&none, None, 47, 47, Some("no height is set")),
            (
                &none,
                freeze,
                35,
                35,
                Some("the database ends at height 35"),
            ),
            (&none, freeze, 35, 36, Some("the build ended at height 35")),
            // The first block of the pool would be frozen, wherever the database ends.
            (
                &none,
                Some(Height(10)),
                36,
                36,
                Some("the pool has no blocks before that"),
            ),
            (
                &none,
                Some(Height(9)),
                5,
                5,
                Some("the pool has no blocks before that"),
            ),
            (&root, freeze, 36, 1_036, Some("only final at height 1037")),
            (&root, freeze, 36, 1_037, None),
        ] {
            let note = sapling_note(values, Height(10), freeze, Height(to), Height(tip), None);
            assert_eq!(note.is_some(), expected.is_some(), "{note:?}");
            if let (Some(note), Some(expected)) = (note, expected) {
                assert!(note.contains(expected), "{note}");
                assert!(!note.contains('\n'), "{note}");
            }
        }
    }

    /// A frontier can't be at or above the height at which recovery activates.
    #[test]
    fn a_missing_ironwood_frontier_is_explained() {
        let _init_guard = zakura_test::init();
        let parameters = testnet::Parameters::new_regtest(testnet::RegtestParameters {
            activation_heights: testnet::ConfiguredActivationHeights {
                nu6_3: Some(1),
                ..Default::default()
            },
            ..Default::default()
        })
        .expect("the parameters are valid");
        let without_recovery = Network::new_configured_testnet(parameters.clone());
        let network = Network::new_configured_testnet(
            parameters
                .with_recovery_activation_height(Height(20))
                .expect("these are Regtest parameters"),
        );

        assert_eq!(ironwood_note(&without_recovery, Height(20)), None);
        assert_eq!(ironwood_note(&network, Height(19)), None);
        let note = ironwood_note(&network, Height(20)).expect("recovery is active");
        assert!(note.contains("recovery activates at height 20"), "{note}");
    }

    #[test]
    fn source_has_the_form_of_the_constants() {
        let _init_guard = zakura_test::init();

        let end = RecoveryRoot {
            height: Height(21),
            hash: block::Hash([1; 32]),
            notes: 5,
            root: Some([2; 32]),
        };
        let array = |byte: &str| format!("[{}]", [byte; 32].join(", "));
        let values = HardcodedRecoveryTrees {
            sapling: Some(end),
            orchard: Some(RecoveryFrontier {
                end,
                hashes: vec![[3; 32], [0xab; 32]].into(),
            }),
            construction: "name",
            ironwood: None,
        };

        let expected = format!(
            "\
HardcodedRecoveryTrees {{
    construction: \"name\",
    sapling: Some(RecoveryRoot {{
        height: Height(21),
        // Block {block}
        hash: block::Hash({one}),
        notes: 5,
        root: Some({two}),
    }}),
    orchard: Some(RecoveryFrontier {{
        end: RecoveryRoot {{
            height: Height(21),
            // Block {block}
            hash: block::Hash({one}),
            notes: 5,
            root: Some({two}),
        }},
        hashes: Cow::Borrowed(&[
            {three},
            {last},
        ]),
    }}),
    ironwood: None,
}}",
            block = "01".repeat(32),
            one = array("0x01"),
            two = array("0x02"),
            three = array("0x03"),
            last = array("0xab"),
        );
        assert_eq!(rust_source(&values), expected);
    }

    #[test]
    fn source_of_a_tree_without_notes_has_no_root() {
        let _init_guard = zakura_test::init();

        let end = RecoveryRoot {
            height: Height(21),
            hash: block::Hash([1; 32]),
            notes: 0,
            root: None,
        };
        let values = HardcodedRecoveryTrees {
            construction: "name",
            sapling: Some(end),
            orchard: None,
            ironwood: Some(RecoveryFrontier {
                end,
                hashes: Vec::new().into(),
            }),
        };

        let expected = format!(
            "\
HardcodedRecoveryTrees {{
    construction: \"name\",
    sapling: Some(RecoveryRoot {{
        height: Height(21),
        // Block {block}
        hash: block::Hash({hash}),
        notes: 0,
        root: None,
    }}),
    orchard: None,
    ironwood: Some(RecoveryFrontier {{
        end: RecoveryRoot {{
            height: Height(21),
            // Block {block}
            hash: block::Hash({hash}),
            notes: 0,
            root: None,
        }},
        hashes: Cow::Borrowed(&[
        ]),
    }}),
}}",
            block = "01".repeat(32),
            hash = format!("[{}]", ["0x01"; 32].join(", ")),
        );
        assert_eq!(rust_source(&values), expected);
    }
}

//! Writes recovery tree values as Rust source code.

use std::fmt::Write;

use zakura_chain::parameters::{HardcodedRecoveryTrees, RecoveryFrontier, RecoveryRoot};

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
    use zakura_chain::block::{self, Height};

    use super::*;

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

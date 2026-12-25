//! Tests for the hardcoded recovery tree values.

use crate::{
    parameters::{testnet, ShieldedPoolFreezes},
    recovery_tree::{Ironwood, Orchard, Sapling, SaplingRecoveryTree, CLOSED_POOL_DEPTH},
};

use super::*;

/// Panics if a value can't be right for `network`, where the Sapling pool is frozen from
/// `sapling_freeze`.
///
/// This can't tell whether the values belong to the chain. It does not find a mistyped Sapling root or block
/// hash, a wrong number of Sapling notes that fits in the tree, or a frontier with another height where its
/// pool is active.
fn check(network: &Network, sapling_freeze: Option<Height>) {
    let trees = network.recovery_trees();
    assert_eq!(
        trees.construction, RECOVERY_TREE_CONSTRUCTION,
        "the values are from trees that this version does not build"
    );

    if let Some(end) = &trees.sapling {
        assert!(end.notes <= SaplingRecoveryTree::CAPACITY, "too many notes");
        assert_eq!(
            end.root.is_some(),
            end.notes > 0,
            "only a tree with notes has a root"
        );
        // Without a freeze, the root is not final.
        let freeze = sapling_freeze.expect("the pool is frozen");
        assert_eq!(end.height.next().ok(), Some(freeze), "not the last block");
    }
    if let Some(frontier) = &trees.orchard {
        frontier
            .tree::<Orchard, CLOSED_POOL_DEPTH>()
            .expect("the Orchard frontier is a tree");
    }
    if let Some(frontier) = &trees.ironwood {
        frontier
            .tree::<Ironwood, 32>()
            .expect("the Ironwood frontier is a tree");
    }
    for pool in ShieldedPool::ALL {
        if let Some(end) = trees.root(pool) {
            let blocks = network.hardcoded_recovery_tree_blocks(pool);
            assert!(
                blocks.is_some_and(|blocks| blocks.contains(&end.height)),
                "the {pool} pool is not active, or recovery is"
            );
        }
    }
}

#[test]
fn values_in_the_source_are_consistent() {
    let _init_guard = zakura_test::init();

    for network in [Network::Mainnet, Network::new_default_testnet()] {
        // Nodes only accept another configured height until one is built in. So a release with the root
        // needs the freeze too.
        let freeze = ShieldedPoolFreezes::builtin(&network).get(ShieldedPool::Sapling);
        check(&network, freeze.map(|freeze| freeze.height));
    }
}

/// Returns a Regtest network where every pool is active, and recovery activates at height 20.
fn regtest(trees: HardcodedRecoveryTrees) -> Network {
    let parameters = testnet::Parameters::new_regtest(testnet::RegtestParameters {
        activation_heights: testnet::ConfiguredActivationHeights {
            nu6_3: Some(1),
            ..Default::default()
        },
        ..Default::default()
    })
    .expect("the parameters are valid")
    .with_recovery_activation_height(Height(20))
    .and_then(|parameters| parameters.with_recovery_trees(trees))
    .expect("these are Regtest parameters");
    Network::new_configured_testnet(parameters)
}

/// Returns values with five notes in every tree.
fn valid_trees() -> HardcodedRecoveryTrees {
    fn tree<P: RecoveryPool, const DEPTH: u8>(leaf: P::Leaf) -> RecoveryTree<P, DEPTH> {
        let mut tree = RecoveryTree::default();
        tree.append(&[leaf; 5]).expect("five notes fit");
        tree
    }
    let (height, hash) = (Height(19), block::Hash([7; 32]));

    HardcodedRecoveryTrees {
        construction: RECOVERY_TREE_CONSTRUCTION,
        sapling: Some(RecoveryRoot::new(
            height,
            hash,
            &tree::<Sapling, CLOSED_POOL_DEPTH>([1; 116]),
        )),
        orchard: Some(RecoveryFrontier::new(
            height,
            hash,
            &tree::<Orchard, CLOSED_POOL_DEPTH>([2; 148]),
        )),
        ironwood: Some(RecoveryFrontier::new(
            height,
            hash,
            &tree::<Ironwood, 32>([3; 64]),
        )),
    }
}

/// The check of the values in the source finds the mistakes that it can find.
#[test]
fn inconsistent_values_are_found() {
    let _init_guard = zakura_test::init();
    let valid = valid_trees();
    let freeze = Some(Height(20));
    check(&regtest(HardcodedRecoveryTrees::NONE), None);
    check(&regtest(valid.clone()), freeze);
    // The Sapling tree ends at its freeze, which can also be after recovery activates.
    let mut late_freeze = valid.clone();
    late_freeze
        .sapling
        .as_mut()
        .expect("the values have a Sapling root")
        .height = Height(30);
    check(&regtest(late_freeze), Some(Height(31)));

    let mistakes: [fn(&mut RecoveryFrontier); 7] = [
        |frontier| frontier.end.root = Some([1; 32]),
        |frontier| frontier.end.root = None,
        |frontier| frontier.end.notes += 1,
        |frontier| frontier.hashes.to_mut()[1][0] ^= 1,
        |frontier| frontier.hashes.to_mut().truncate(1),
        |frontier| frontier.end.height = Height(0),
        |frontier| frontier.end.height = Height(20),
    ];
    // The Sapling root is for the block before the freeze, so there must be one.
    let mut wrong = vec![
        (valid.clone(), None),
        (valid.clone(), Some(Height(19))),
        (valid.clone(), Some(Height(21))),
    ];
    for mistake in mistakes {
        for pool in [ShieldedPool::Orchard, ShieldedPool::Ironwood] {
            let mut trees = valid.clone();
            let frontier = match pool {
                ShieldedPool::Orchard => &mut trees.orchard,
                _ => &mut trees.ironwood,
            };
            mistake(frontier.as_mut().expect("the values have a frontier"));
            wrong.push((trees, freeze));
        }
    }
    let mut other_construction = valid.clone();
    other_construction.construction = "salt_00000000";
    wrong.push((other_construction, freeze));
    // The freeze is right for this root, but the pool is not active yet.
    let mut too_early = valid.clone();
    too_early
        .sapling
        .as_mut()
        .expect("the values have a Sapling root")
        .height = Height(0);
    wrong.push((too_early, Some(Height(1))));
    let mistakes: [fn(&mut RecoveryRoot); 2] = [|end| end.root = None, |end| end.notes = 0];
    for mistake in mistakes {
        let mut trees = valid.clone();
        mistake(trees.sapling.as_mut().expect("the values have a root"));
        wrong.push((trees, freeze));
    }
    let mut too_many = valid;
    too_many
        .sapling
        .as_mut()
        .expect("the values have a Sapling root")
        .notes = SaplingRecoveryTree::CAPACITY + 1;
    wrong.push((too_many, freeze));

    for (trees, freeze) in wrong {
        let network = regtest(trees.clone());
        assert!(
            std::panic::catch_unwind(|| check(&network, freeze)).is_err(),
            "not found: {trees:?}, frozen from {freeze:?}"
        );
    }
}

/// A tree can end, or a frontier can be made, before there is a note. Such a tree has no root.
#[test]
fn values_without_notes_have_no_root() {
    let _init_guard = zakura_test::init();
    let (height, hash) = (Height(19), block::Hash([7; 32]));

    let orchard = RecoveryTree::<Orchard, CLOSED_POOL_DEPTH>::default();
    let trees = HardcodedRecoveryTrees {
        sapling: Some(RecoveryRoot::new(
            height,
            hash,
            &SaplingRecoveryTree::default(),
        )),
        orchard: Some(RecoveryFrontier::new(height, hash, &orchard)),
        ..HardcodedRecoveryTrees::NONE
    };
    let end = RecoveryRoot {
        height,
        hash,
        notes: 0,
        root: None,
    };
    assert_eq!(trees.root(ShieldedPool::Sapling), Some(&end));
    assert_eq!(trees.root(ShieldedPool::Orchard), Some(&end));
    let frontier = trees.orchard.clone().expect("it was just set");
    assert_eq!(frontier.tree(), Ok(orchard));
    let mut wrong = frontier;
    wrong.end.root = Some([0; 32]);
    assert_eq!(
        wrong.tree::<Orchard, CLOSED_POOL_DEPTH>(),
        Err(RecoveryFrontierError::Root)
    );
    check(&regtest(trees), Some(Height(20)));
}

/// Only Regtest can have values that are not in the source.
#[test]
fn public_networks_only_have_the_values_in_the_source() {
    let _init_guard = zakura_test::init();

    assert_eq!(regtest(valid_trees()).recovery_trees(), &valid_trees());

    let testnet = Network::new_default_testnet();
    let parameters = testnet.parameters().expect("this is a Testnet");
    assert_eq!(testnet.recovery_trees(), &TESTNET);
    assert_eq!(
        testnet::Parameters::clone(&parameters).with_recovery_trees(valid_trees()),
        None
    );
    let custom = testnet::Parameters::build()
        .to_network()
        .expect("the default parameters are valid");
    assert_eq!(custom.recovery_trees(), &HardcodedRecoveryTrees::NONE);
}

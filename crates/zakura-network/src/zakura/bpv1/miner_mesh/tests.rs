use super::super::{
    fuzz::chain::compact_meta,
    service::decode_meta_envelope,
    test_support::{node_id, regtest_nu7},
};
use super::*;

pub(super) fn proposal() -> (Key, CommitmentFields, MetaEnvelope) {
    let mut env = *decode_meta_envelope(block::Hash([0; 32]), compact_meta()).unwrap();
    let header = parse_header(&env.header_bytes).unwrap();
    env.block_id = header.hash();
    let fields = CommitmentFields {
        chain_id: regtest_nu7().genesis_hash().0,
        compact: env.compact.clone(),
        manifest: None,
        profile_id: W2_PROFILE_ID,
        coding: env.coding,
        part_root: env.part_root,
        proposer_node: env.proposer_node,
    };
    (Key::new(header.previous_block_hash, &fields), fields, env)
}

pub(super) fn reference(key: Key, env: &MetaEnvelope) -> Reference {
    Reference {
        key,
        header: env.header_bytes.clone(),
        binding: env.binding.clone(),
    }
}

#[test]
fn exact_c2_hit_restores_the_original_envelope_only_for_the_admitted_solve() {
    let network = regtest_nu7();
    let (key, fields, env) = proposal();
    assert_eq!(key.format, MetaForm::Compact);
    let candidate = Candidate::check(&network, key.parent, key, fields).unwrap();
    let admitted = (env.block_id, Height(1));
    let hit = candidate
        .resolve(&network, admitted, reference(key, &env))
        .unwrap();
    assert_eq!(hit.announcement, env);
    assert!(hit.split_hints.is_none());
    assert!(Arc::ptr_eq(&hit.tree, &candidate.tree));

    let mut invalid = reference(key, &env);
    invalid.binding.light_client_root[0] ^= 1;
    assert!(candidate.resolve(&network, admitted, invalid).is_none());
    assert!(candidate
        .resolve(
            &network,
            (block::Hash([7; 32]), Height(1)),
            reference(key, &env)
        )
        .is_none());

    let mut wrong_parent = reference(key, &env);
    wrong_parent.header[4] ^= 1;
    let admitted = (
        parse_header(&wrong_parent.header).unwrap().hash(),
        Height(1),
    );
    assert!(candidate
        .resolve(&network, admitted, wrong_parent)
        .is_none());
}

#[test]
fn refuse_bad_offers_before_acknowledging() {
    let network = regtest_nu7();
    let (key, fields, _) = proposal();
    let check = |offered, fields| Candidate::check(&network, key.parent, offered, fields).is_none();
    assert!(check(
        Key {
            proposer: node_id(9),
            ..key
        },
        fields.clone()
    ));
    assert!(check(
        Key {
            parent: block::Hash([9; 32]),
            ..key
        },
        fields.clone()
    ));
    let mut bad_tree = fields;
    bad_tree.part_root[0] ^= 1;
    assert!(check(Key::new(key.parent, &bad_tree), bad_tree));
}

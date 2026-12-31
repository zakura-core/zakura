use super::super::{
    coinbase_paths, commitment_script,
    service::{decode_meta_envelope, verify_envelope_commitment},
    split::Manifest,
    test_support::{block_of, build_v6_coinbase, build_v6_tx, committed_coinbase, regtest_nu7},
};
use super::tests::{proposal, reference};
use super::*;
use zakura_chain::serialization::ZcashSerialize;

pub(super) fn split_proposal(payout: &[u8]) -> (Key, CommitmentFields, MetaEnvelope) {
    let (c2, mut fields, mut env) = proposal();
    fields.manifest = Manifest::prepare(&fields.coding, fields.compact.as_ref().unwrap(), 1);
    let key = Key::new(c2.parent, &fields);
    assert_eq!(key.format, MetaForm::Split);
    assert_ne!(key.digest, c2.digest);
    let mut script = commitment_script(key.digest);
    script[4] = key.format.version();
    let commitment = committed_coinbase(Height(1), &script).outputs()[1].clone();
    let coinbase = build_v6_coinbase(Height(1), payout, 1_000_000, vec![commitment], &[]);
    let tx = build_v6_tx(Height(1), 7);
    let block = block_of([3; 32], vec![Arc::new(coinbase), Arc::new(tx)]);
    let paths = coinbase_paths(&block).unwrap();
    env.block_id = block.header.hash();
    env.header_bytes = block.header.zcash_serialize_to_vec().unwrap();
    env.binding = CoinbaseBinding {
        coinbase: paths.coinbase,
        txid_siblings: paths.txid_siblings,
        auth_siblings: paths.auth_siblings,
        light_client_root: [3; 32],
    };
    env.manifest = fields.manifest.clone();
    (key, fields, env)
}

#[test]
fn split_candidate_needs_the_exact_manifest_and_a_fresh_c3_binding() {
    let network = regtest_nu7();
    let (key, mut fields, env) = split_proposal(&[0x51]);
    let (_, _, old) = proposal();
    let candidate = Candidate::check(&network, key.parent, key, fields.clone()).unwrap();
    assert!(candidate
        .resolve(&network, (old.block_id, Height(1)), reference(key, &old))
        .is_none());
    let resolved = candidate
        .resolve(&network, (env.block_id, Height(1)), reference(key, &env))
        .unwrap();
    let announcement = decode_meta_envelope(env.block_id, *env.header_meta()).unwrap();
    assert_eq!(resolved.announcement, *announcement);
    assert_eq!(resolved.split_hints, env.compact);
    assert!(Arc::ptr_eq(&resolved.tree, &candidate.tree));

    // Alter a hint without touching its length or the leaf table. C3 commits
    // to the manifest, so checking only the digest would accept this offer.
    let compact = fields.compact.as_mut().unwrap();
    Arc::make_mut(&mut compact.0)[5] ^= 1;
    assert!(compact
        .checked_tree(&fields.coding, &fields.part_root)
        .is_some());
    assert_eq!(Key::new(key.parent, &fields), key);
    assert!(Candidate::check(&network, key.parent, key, fields).is_none());
}

#[test]
fn split_hit_obeys_the_wire_coinbase_limit_even_with_a_valid_binding() {
    let network = regtest_nu7();
    let (key, fields, env) = split_proposal(&vec![0x51; MAX_ANNOUNCE_COINBASE_BYTES]);
    assert!(env.binding.coinbase.len() > MAX_ANNOUNCE_COINBASE_BYTES);
    assert!(verify_envelope_commitment(&network, Height(1), fields.chain_id, &env).is_some());
    let candidate = Candidate::check(&network, key.parent, key, fields).unwrap();
    assert!(candidate
        .resolve(&network, (env.block_id, Height(1)), reference(key, &env))
        .is_none());
}

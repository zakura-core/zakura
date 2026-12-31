use super::super::{
    coinbase_paths, commitment_script,
    service::decode_meta_envelope,
    split::Manifest,
    test_support::{block_of, build_v6_tx, committed_coinbase, regtest_nu7},
};
use super::tests::{proposal, reference};
use super::*;
use std::sync::Arc;
use zakura_chain::serialization::ZcashSerialize;

#[test]
fn split_candidate_needs_the_exact_manifest_and_a_fresh_c3_binding() {
    let network = regtest_nu7();
    let (c2, mut fields, old) = proposal();
    fields.manifest = Manifest::prepare(&fields.coding, fields.compact.as_ref().unwrap(), 1);
    let key = Key::new(c2.parent, &fields);
    assert_eq!(key.format, MetaForm::Split);
    assert_ne!(key.digest, c2.digest);
    let candidate = Candidate::check(&network, key.parent, key, fields.clone()).unwrap();
    assert!(candidate
        .resolve(&network, (old.block_id, Height(1)), reference(key, &old))
        .is_none());

    let mut script = commitment_script(key.digest);
    script[4] = key.format.version();
    let coinbase = committed_coinbase(Height(1), &script);
    let tx = build_v6_tx(Height(1), 7);
    let block = block_of([3; 32], vec![Arc::new(coinbase), Arc::new(tx)]);
    let paths = coinbase_paths(&block).unwrap();
    let mut env = old;
    env.block_id = block.header.hash();
    env.header_bytes = block.header.zcash_serialize_to_vec().unwrap();
    env.binding = CoinbaseBinding {
        coinbase: paths.coinbase,
        txid_siblings: paths.txid_siblings,
        auth_siblings: paths.auth_siblings,
        light_client_root: [3; 32],
    };
    env.manifest = fields.manifest.clone();
    let resolved = candidate
        .resolve(&network, (env.block_id, Height(1)), reference(key, &env))
        .unwrap();
    assert_eq!(resolved, env);
    let announcement = decode_meta_envelope(env.block_id, *resolved.header_meta()).unwrap();
    env.compact = None;
    assert_eq!(*announcement, env);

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

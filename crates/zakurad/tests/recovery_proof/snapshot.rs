//! Rebuild the pre-activation tree from the bytes of every funding transaction.
use super::*;
use orchard::{circuit::RecoveryTree, note::Rho};

async fn replay(node: &RunningNode, tip: Height) -> Value {
    assert_eq!(node.call("getblockcount", json!([])).await, json!(tip.0));
    let genesis = node.block(0).await.hash();
    let mut parent = genesis;
    let mut leaves = Vec::new();
    for height in 1..=tip.0 {
        let block = node.block(height).await;
        assert_eq!(
            block.header.previous_block_hash, parent,
            "parent at {height}"
        );
        for tx in &block.transactions {
            let raw = tx.zcash_serialize_to_vec().unwrap();
            let parsed = Transaction::read(raw.as_slice(), BranchId::Nu6_3).unwrap();
            if let Some(bundle) = parsed.ironwood_bundle() {
                for action in bundle.actions().iter() {
                    let rho = Rho::from_bytes(&action.nullifier().to_bytes()).unwrap();
                    leaves.push(LegacyLeaf::from_parts(*action.cmx(), rho));
                }
            }
        }
        parent = block.hash();
    }
    let count = leaves.len();
    let computed = RecoveryTree::build(leaves).unwrap().anchor();
    let trusted = node.recovery_tree(tip).await;
    assert_eq!(computed.to_bytes(), root(&trusted).to_bytes());
    json!({
        "genesis": hex::encode(genesis.0),
        "ironwood_activation": 1,
        "recovery_activation": tip.0 + 1,
        "tip_height": tip.0,
        "tip_hash": hex::encode(parent.0),
        "count": count,
        "root": hex::encode(computed.to_bytes()),
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn restored_funding_chains_match_raw_replay() {
    let tip = Height(258);
    let net = network(Some(Height(tip.0 + 1)));
    let address = Wallet::new().address();
    let source = tempfile::tempdir().unwrap();
    let config = node_config(&net, source.path(), &address);
    let node = RunningNode::start(&config, source.path()).await;
    for n in [50, 50, 50, 50, 50, 8] {
        node.call("generate", json!([n])).await;
    }
    let expected = replay(&node, tip).await;
    assert!(expected["count"].as_u64().unwrap() >= 256);
    node.stop();
    for _ in 0..2 {
        let dir = tempfile::tempdir().unwrap();
        let copy = node_config(&net, dir.path(), &address);
        copy_dir(&config.state.cache_dir, &copy.state.cache_dir);
        let restored = RunningNode::start(&copy, dir.path()).await;
        assert_eq!(replay(&restored, tip).await, expected);
        restored.call("generate", json!([1])).await;
        assert_eq!(
            restored.call("getblockcount", json!([])).await,
            json!(tip.0 + 1)
        );
        restored.stop();
    }
}

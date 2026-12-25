//! Gets the paths of notes from a head and a table that a server builds from the blocks of the node. The
//! wallet reads rows of the table with encrypted queries.
//!
//! The server side uses the publisher and the query server of wallet-libraries, and the wallet side its
//! client. Neither uses the tree code of the node or of Common. The test does not check that the
//! queries hide which row the wallet wants. What the server can learn from them is in
//! `docs/recovery-witness-pir.md` of wallet-libraries, at the commit in `Cargo.toml`.

use zakura_pir_client::recovery_witness::{Client, Head, Plan, LAYOUT};
use zakura_pir_publisher::recovery_witness::NoteTree;
use zakura_pir_query_server::recovery_witness::server::Server;
use zakura_recovery_tree::{LowerSiblings, MerklePath, Pool};

use super::{
    section_roots::{compact_blocks, trusted_tree, wallet_paths::CompactBlock, LocatedNote},
    *,
};

const NETWORK: &str = "Regtest";

#[tokio::test(flavor = "multi_thread")]
async fn privately_fetched_paths_recover_notes() {
    // Recovery activates right after the first anchor, so the proofs can use both.
    let net = network(Some(Height(259)));
    let wallet = Wallet::new();
    let dir = tempfile::tempdir().expect("a temporary directory is created");
    let config = node_config(&net, dir.path(), &wallet.address());
    let node = RunningNode::start(&config, dir.path()).await;

    // Every block reward makes one Ironwood note, and a group has 256 notes. So the first group is
    // full, and the second one has two notes.
    mine(&node, 258).await;
    let first_anchor = Height(258);
    let chain = compact_blocks(&node).await;
    let (head_bytes, server) = publish(&chain);
    let server = server.expect("a group is full");

    // The wallet only uses a head that fits the tree of a block it scanned.
    let head = checked_head(&node, &head_bytes, first_anchor).await;
    let notes = wallet.notes(&node).await;
    let old = LocatedNote::find(&notes, &chain, Height(100));
    let new = LocatedNote::find(&notes, &chain, first_anchor);
    assert_eq!(head.table_groups(), 1);

    // The old note is in the full group, so it needs a row. The newest one is in the head.
    assert_eq!(head.needs_row(old.position, &old.leaf, None), Ok(true));
    assert_eq!(head.needs_row(new.position, &new.leaf, None), Ok(false));
    let old_stored = fetch_row(&head, &server, &old);
    let first_root = root(&node.recovery_tree(first_anchor).await);
    let first = [
        old.input(
            &node,
            first_anchor,
            &head_path(&head, &old, Some(&old_stored)),
        )
        .await,
        new.input(&node, first_anchor, &head_path(&head, &new, None))
            .await,
    ];

    // The next blocks fill the second group, so the server publishes a new table with two rows. The
    // stored siblings of the old note still fit, the note that was new needs the row of its group
    // now, and the newest note is in the head.
    mine(&node, 256).await;
    let second_anchor = Height(514);
    let chain = compact_blocks(&node).await;
    let (head_bytes, server) = publish(&chain);
    let server = server.expect("two groups are full");
    let head = checked_head(&node, &head_bytes, second_anchor).await;
    assert_eq!(head.table_groups(), 2);
    assert_eq!(
        head.needs_row(old.position, &old.leaf, Some(&old_stored)),
        Ok(false)
    );
    assert_eq!(head.needs_row(new.position, &new.leaf, None), Ok(true));
    let new_stored = fetch_row(&head, &server, &new);
    let notes = wallet.notes(&node).await;
    let newest = LocatedNote::find(&notes, &chain, second_anchor);
    // One proof spends two notes, so the newest one is only compared with the node.
    newest
        .input(&node, second_anchor, &head_path(&head, &newest, None))
        .await;
    let second_root = root(&node.recovery_tree(second_anchor).await);
    let second = [
        old.input(
            &node,
            second_anchor,
            &head_path(&head, &old, Some(&old_stored)),
        )
        .await,
        new.input(
            &node,
            second_anchor,
            &head_path(&head, &new, Some(&new_stored)),
        )
        .await,
    ];
    node.stop();

    let (key, first, second) = in_proof_time(move || {
        let key = JoinSplitRecoveryKey::<2>::new().expect("the statement compiles");
        let first = wallet.recover(&key, first_root, first);
        let second = wallet.recover(&key, second_root, second);
        (key, first, second)
    });
    for (statement, proof) in [&first, &second] {
        assert!(key.verify(statement, &SIGHASH, proof));
    }
    let state = open_state(&config, &net).await;
    assert_eq!(check(&state, &first.0).await, Ok(()));
    assert_eq!(check(&state, &second.0).await, Ok(()));
}

/// Mines `blocks` blocks, a few in each call, so that no call comes near the timeout of the RPC.
async fn mine(node: &RunningNode, blocks: u32) {
    for done in (0..blocks).step_by(50) {
        node.call("generate", json!([(blocks - done).min(50)]))
            .await;
    }
}

/// Fetches the row of the group of `note` from `server` with encrypted queries, as a wallet does, and
/// returns the lower siblings of the note in it.
fn fetch_row(head: &Head, server: &Server, note: &LocatedNote) -> LowerSiblings {
    let client = Client::open(head, NETWORK, &server.session_file())
        .expect("the table is the one the head names");
    let group = LAYOUT.group_of(note.position);
    let batch = Plan::new(&client, [group])
        .and_then(|plan| plan.prepare(&client))
        .expect("the table has the group");
    let responses: Vec<Vec<u8>> = batch
        .bodies()
        .map(|query| server.respond(query).expect("the query is for this table"))
        .collect();
    let rows = batch.finish(&responses).expect("the server answered");
    head.check_row(note.position, &note.leaf, &rows[&group])
        .expect("the row has the note, and fits the head")
}

/// Builds the head and the table for the last block of `chain` as a server does, from the commitment
/// and the nullifier of every Ironwood Action. Returns the encoded head, and a query server for its table
/// if a group is full.
fn publish(chain: &[CompactBlock]) -> (Vec<u8>, Option<Server>) {
    let mut tree = NoteTree::new(NETWORK, Pool::Ironwood).expect("the network name is valid");
    let hashes: Vec<_> = chain
        .iter()
        .flat_map(|block| block.leaves(Pool::Ironwood))
        .zip(0..)
        .map(|(leaf, position)| leaf.hash(position))
        .collect();
    tree.append(0, &hashes).expect("the tree has room");
    let table = tree
        .rows()
        .map(|rows| rows.build().expect("the rows make a table"));
    let tip = chain.last().expect("the node has mined blocks");
    let head = tree
        .head(table.as_ref(), tip.height, tip.hash)
        .expect("the table has every full group")
        .encode(NETWORK)
        .expect("the network name is valid");
    let server = table.map(|table| Server::new(table.into_table()).expect("the table is valid"));
    (head, server)
}

/// Reads the head that the server published, and checks it against the tree of the node at `height`.
async fn checked_head(node: &RunningNode, bytes: &[u8], height: Height) -> Head {
    let head = Head::parse(bytes, NETWORK, Pool::Ironwood, LAYOUT).expect("the head is readable");
    head.check(&trusted_tree(node, height).await)
        .expect("the head has the tree of the node");
    head
}

/// Returns the path of `note` under `head`, and checks that it leads from the note's leaf to the root of
/// the head. A note in a full group needs the `stored` siblings from its row.
fn head_path(head: &Head, note: &LocatedNote, stored: Option<&LowerSiblings>) -> MerklePath {
    let path = head
        .path(note.position, &note.leaf, stored)
        .expect("the head and the stored siblings give the path");
    assert_eq!(path.root(&note.leaf).ok(), head.root());
    path
}

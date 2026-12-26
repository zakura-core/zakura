# Recovery proof on Regtest

These tests recover Ironwood notes that a Regtest node mined, with real recovery proofs. They check that the
trees in [`docs/design/pq-recovery-trees.md`](../../docs/design/pq-recovery-trees.md) fit the proof in
[Zakura Common](https://github.com/zakura-core/common/pull/1042).

```console
cd qa/recovery-proof
cargo test
```

The first test starts a node and a wallet. The wallet gets a frontier from the `z_getrecoverytreestate` RPC, and
builds the paths of its notes from that and the blocks. There is no recovery transaction yet, so the test
gives the root and the nullifiers of each proof to the state of the node, and verifies the proof itself.

The tests in `section_roots.rs` rebuild the paths as a real wallet would, without the tree code of the node.
They use the `zakura-recovery-tree` library of
[wallet-libraries](https://github.com/zakura-core/wallet-libraries), and give it only three things:

- a section roots file (section 5.6 of the design)
- the data that compact blocks have
- the tree roots that the wallet already trusts, only to compare them with the file and its own results

The trusted roots come from the node: from its RPC for Ironwood, and from its tree code for Sapling and
Orchard. The tests use sections of 4 notes, so that a few blocks fill several.

- **Ironwood:** the node mines the notes, and its builder makes the file. The wallet rebuilds the path of a
  note in an old section and of one in the newest blocks. Both paths and the root must be the ones of the node.
  A recovery proof with them must verify, and the node must accept its root. Then the node mines more blocks,
  the wallet updates both paths, and all of this is checked again.
- **Sapling and Orchard:** the node does not mine to these pools, so the notes come from a few old blocks
  of Mainnet and Testnet in the test vectors of the node. The wallet library writes the file, with section
  roots from the tree code of the node. The test compares the root and the path of every note, and makes no
  proof.

The test in `recovery_witness.rs` gets the paths (the recovery witnesses) from a server instead, with
encrypted queries. The node mines 258 blocks, one Ironwood note each, so the first group of 256 notes is full.
As a server would, the test builds a table with one row for each full group, and a public head with the rest
of the tree. The wallet checks the head against the tree of the node, gets the row of an old note with
encrypted queries, and takes the path of the newest note from the head alone. Both paths must be the same as
the paths built from the frontier and the blocks of the node, and a recovery proof with them must verify.
After 256 more blocks the second group is full, and the wallet updates both paths and makes a second proof.
The old note needs no new query for that. The test does not check that the queries hide which row the wallet
wants. What the server can learn from them is in the
[description of the lookup](https://github.com/zakura-core/wallet-libraries/blob/6990c5114e4914486aa2fb13f5ad780eeef41a2b/docs/recovery-witness-pir.md).

This package is not a member of the workspace, because the proof code and the wallet library are not
released. So the dependencies of the node stay as they are, and continuous integration does not run these
tests. To use another commit of Common, change the `rev` of all its crates in `Cargo.toml`.

Nothing keeps `Cargo.lock` current when the node's dependencies change, so it can lag behind. `--locked` then
fails. Run `cargo test` without it to update what changed, and commit the new `Cargo.lock`.

### Check the live compact and private services

Run this from the standalone QA workspace. Build the two service repositories
separately. Set `ZTREAMER_REPO` to the Ztreamer checkout and `ZTREAMERD`
to its executable. Set `WALLET_PIR_REPO` to the wallet-pir checkout and
`WALLET_PIR_BIN` to the directory containing both `pir-publisher` and
`pir-query-server` built with the `recovery-witness` feature. All four
paths and the path in `RECOVERY_SCAN` (the wallet-libraries SQLite
driver built from the wallet-libraries workspace as shown below)
must be absolute. Install Python 3, grpcurl and OpenSSL with support
for the req command's -addext option.

In wallet-libraries, build the scanner and set its path in the test environment.

```sh
cargo build --locked -p zakura-pir-client --example recovery_wallet --features recovery-witness-wallet,sqlite,testing,lightwalletd
export RECOVERY_SCAN="$PWD/target/debug/examples/recovery_wallet"
```

In the standalone QA workspace, run the live test.

```sh
cargo test --locked --features live-services --test regtest -- --exact live::live_services_agree
```

The test mines a private Regtest chain, compares the hashes and Ironwood
actions returned over gRPC with each block, and retrieves an old note's
group through the query server. The publisher and query server exchange
data over a local TLS fixture. The node supplies the independent root.
The wallet scans all 258 rewards, switches from compact recovery to PIR and
then repeats in reverse order with fresh databases. It reopens SQLite after
each update and compares every path with a separate restore from the same
public seed. Missing services fail the test. This is a check of the data sources and
does not establish that a recovery spend can be mined.

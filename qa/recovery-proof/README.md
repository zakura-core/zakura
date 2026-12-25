# Recovery proof on Regtest

This test recovers Ironwood notes that a Regtest node mined, with a real recovery proof. It checks that the
trees in [`docs/design/pq-recovery-trees.md`](../../docs/design/pq-recovery-trees.md) fit the proof in
[Zakura Common](https://github.com/zakura-core/common/pull/1042).

```console
cd qa/recovery-proof
cargo test
```

The test starts a node and a wallet. The wallet gets a frontier from the `z_getrecoverytreestate` RPC, and
builds the paths of its notes from that and the blocks. There is no recovery transaction yet, so the test
gives the root and the nullifiers of each proof to the state of the node, and verifies the proof itself.

This package is not a member of the workspace, because the proof code is not released. So the dependencies of
the node stay as they are, and continuous integration does not run this test. To use another commit of Common,
change every `rev` in `Cargo.toml`.

Nothing keeps `Cargo.lock` current when the node's dependencies change, so it can lag behind. `--locked` then
fails. Run `cargo test` without it to update what changed, and commit the new `Cargo.lock`.

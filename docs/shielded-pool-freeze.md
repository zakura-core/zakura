# Shielded pool freezes

The draft ZIP [Emergency Freeze of Shielded Pools](https://github.com/zcash/zips/pull/1540)
defines a soft fork held in reserve. From a pool's freeze height, no transaction,
coinbase transactions included, can have a component in that pool:

| Pool       | Components                                                      |
| ---------- | --------------------------------------------------------------- |
| `sapling`  | Sapling spends or outputs, or a V7 value pool entry for Sapling  |
| `orchard`  | Orchard actions, or a V7 value pool entry for Orchard            |
| `ironwood` | Ironwood actions, or a V7 value pool entry for Ironwood          |

A freeze stays in force through later network upgrades. No pool has a freeze
height until a freeze announcement assigns one, so by default nothing changes.

This is a consensus rule. The `--reject-shielded-pool` flag and
`mempool.reject_shielded_pools` setting are a separate, local mempool policy.

## Adopting a freeze

When a freeze announcement assigns a height, set it in the `[consensus]` section
of the config, then restart Zakura:

```toml
[consensus.shielded_pool_freeze_heights]
# An example height. Use the height from the freeze announcement.
sapling = 4_000_000
```

The keys are `sapling`, `orchard`, and `ironwood`, and each one is optional.
`ZAKURA_CONSENSUS__SHIELDED_POOL_FREEZE_HEIGHTS__SAPLING=4000000` sets a height
from the environment. The heights apply to the configured network, including
Regtest and custom testnets.

The Zakura release after the announcement builds the height in. A configured
height equal to the built-in one is fine, so you can remove it after upgrading.
Zakura refuses to start when a configured height:

- differs from the height built into the release;
- is a height that a later announcement replaced;
- is at or below the last checkpoint of the release, and the release doesn't
  build it in. Zakura doesn't check transactions in checkpointed blocks.

`getblockchaininfo` reports each frozen pool in `shieldedPoolFreezes`, with its
height and whether it is `builtin` or `configured`. The field is omitted when no
pool has a freeze height.

## What changes at the freeze height

- The block and mempool transaction verifiers reject a transaction with a
  component in a pool that is frozen at its height. Zakura doesn't penalize the
  peer that sent it, because nodes that haven't adopted the freeze still accept
  it.
- Block sync doesn't accept a block that breaks the freeze, or the blocks after
  it, until a chain without it has more work. It doesn't store the block as
  invalid, because the freeze heights are configuration: after a failed freeze
  moves to a later height, the node verifies the block again once it restarts
  with the new height.
- The mempool drops its transactions when the chain tip reaches the block before
  a freeze height, so it doesn't keep transactions that were verified under the
  old rules.
- Block templates leave out mempool transactions in a frozen pool. From an
  Ironwood freeze height, the coinbase pays the `mining.miner_address`
  transparent receiver instead of its Ironwood one, and `getblocktemplate`
  returns an error when the address has no transparent receiver. Zakura logs a
  warning at startup in that case. Zakura coinbases never pay Sapling or
  Orchard.

## Checking the stored chain

Zakura doesn't verify the blocks that it already has when it starts. So at
startup, before it syncs, it checks the finalized blocks at and above each
freeze height. It skips the blocks up to the highest checkpoint at or below its
finalized tip, when it has that checkpoint's block. It records the heights and
the finalized tip that it checked in a `shielded_pool_freeze_heights` file, next
to the database `version` file, and later starts only check the blocks finalized
since then. A new or lower freeze height is checked from the new height. A long
check logs its progress.

Zakura doesn't restore a non-finalized block with a component in a frozen pool
from its non-finalized state backup, or the blocks after it in its chain. It
verifies them again if block sync downloads them.

If a finalized block has a component in a frozen pool, this node followed a
chain that the freeze rejects, and Zakura refuses to start. The error names the
block and its height `H`. To resynchronize the node from below that block,
either:

- roll the state back with
  `zakurad rollback-state --network <NETWORK> --height H-1`; or
- delete the state cache directory, and let Zakura sync from the start.

A rollback reads the blocks that it removes, so a pruned node may have to delete
its state cache directory instead.

A pruned node advances the record before it prunes blocks that the record
doesn't cover, so it keeps starting after it prunes the blocks above a freeze
height. But when a new or lower freeze height makes the check start below the
lowest height whose transactions the state keeps, Zakura refuses to start with
an error that names both heights. Delete the state cache directory, and let
Zakura sync again.

If the network didn't enforce the freeze at that height, check the freeze
announcement for a replacement height.

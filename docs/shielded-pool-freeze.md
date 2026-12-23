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

## Proposed Sapling pause

The [Sapling pause proposal](https://forum.zcashcommunity.com/t/proposal-to-disable-sapling-withdrawals-on-jan-12th-until-quantum-recovery-goes-live/60414)
depends on community and miner agreement. The authors propose January 12,
2027 and may recommend an earlier pause. Zakura has no built-in Sapling
freeze height. Leave the setting unset until a coordinated announcement
gives a block height for your network, with coin holder vote approval of the plan. 
Do not estimate a height from a date.

NU8 already prevents net deposits into Sapling. Until the freeze height,
the usual withdrawal rules apply. Starting with that block, Zakura rejects
every transaction that uses Sapling, including a withdrawal to another
pool or a transfer that leaves the Sapling balance unchanged. Transactions
that use only Orchard, Ironwood or transparent funds keep their existing
rules. The pause leaves existing Sapling funds in place.

Mining pools, exchanges and custodians should check their payout wallets
and older backups for Sapling funds. The proposal recommends moving those
funds to Ironwood or a post-quantum transparent address before the pause.
The planned recovery may not cover keys exported from zcashd or keys that
do not derive from a seed phrase. Holders of those keys must move their
funds before the pause. See the proposal for wallet guidance.

The proposal calls for a future network upgrade to enable quantum recovery.
Zakura does not lift the freeze automatically at NU9. Keep the freeze in
place until a coordinated upgrade defines the recovery rules. Removing the
setting on your own could put your node on a different chain.

## Adopting a freeze

When a freeze announcement assigns a height, set the affected pool's key
to that integer in the config, then restart Zakura. For a Sapling pause,
set only `sapling` in this table.

```toml
[consensus.shielded_pool_freeze_heights]
# sapling = <announced block height>
```

The keys are `sapling`, `orchard`, and `ironwood`, and each one is optional.
You can also set `ZAKURA_CONSENSUS__SHIELDED_POOL_FREEZE_HEIGHTS__SAPLING`
to the announced height. The heights apply to the configured network, including
Regtest and custom testnets.

After the network enforces the freeze, a release can build the height in.
You can remove a matching setting after upgrading to that release.
Zakura refuses to start in any of these cases.

- The configured height differs from the built-in height.
- A later announcement replaced the configured height.
- The configured height falls at or below the last checkpoint and the release
  lacks a built-in height for that pool. Zakura skips transaction checks in
  checkpointed blocks.

`getblockchaininfo` reports each frozen pool in `shieldedPoolFreezes`, with its
height and whether it is `builtin` or `configured`. The field is omitted when no
pool has a freeze height.

Before activation, check that `shieldedPoolFreezes.sapling.height` matches
the announcement on each node that verifies blocks or serves mining templates.
The field reports the configured schedule even before the pause starts.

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

A pruned node doesn't keep the transactions below its retention window, so the
check reads the count of transactions in each shielded pool that Zakura stores
for every finalized block instead. If the state has no counts for a block that
the check must read, Zakura refuses to start with an error that names its
height. Delete the state cache directory, and let Zakura sync again.

If the network didn't enforce the freeze at that height, check the freeze
announcement for a replacement height.

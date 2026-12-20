# Mine block rewards to a PQ transparent address

From NU8, Zakura v1.10.0 and later can pay block rewards directly to a
post-quantum (PQ) transparent receiver. Use a synced, supported release.
Choose A if your pool keeps Zakura's transactions byte for byte and in
order. Choose B if it builds or edits the first transaction (the coinbase),
even just to change an extra nonce.

## Set up the pool wallet

Create a **PQ-only Unified Address** on the network you mine. Zakura normally
pays a mixed Orchard + PQ address through Ironwood. Verify the receiver list
even if you requested only PQ.

For example, with [zcashd-compat](zcashd-compat.md) v1.4.1, call these wallet
RPCs in order. Replace `4` with the account number returned by the first call.

| Wallet RPC | JSON parameters | What to check |
| --- | --- | --- |
| `z_getnewaccount` | `[]` | Record the new `account`. |
| `z_getaddressforaccount` | `[4, ["orchard"]]` | Issue Orchard first so the next address omits it. |
| `z_getaddressforaccount` | `[4, ["pq"], 0, "high-volume"]` | Use this `address` only if `receiver_types` is exactly `["pq"]`. |

The first PQ address fixes the account's key mode. Reusing the address
publicly links the rewards. Keep spending keys in the wallet.

## A. Use Zakura's coinbase unchanged

Set the address in the Zakura configuration and restart `zakurad`.

```toml
[mining]
miner_address = "<pool's PQ-only Unified Address>"
```

Call `getblocktemplate` on **Zakura** with `[]`. Use `coinbasetxn.data` as
transaction zero, followed by each `transactions[].data` in template order.
Use `defaultroots.merkleroot` and `defaultroots.blockcommitmentshash` in the
header. Continue to the Testnet checks below.

## B. Build or modify the coinbase

Use the same configuration to get a reference template. For the same parent,
height and transaction list, compare your result with Zakura's coinbase.

1. Use a v7 builder. Set the expiry height to the block height. Put pool
   data in the coinbase bundle and leave both transparent input lists empty.
   Preserve the subsidy, lockbox deposits, funding stream payments and any
   required commitments.
2. **Replace the original miner payout.** For an unchanged transaction list,
   pay the same amount as Zakura. Otherwise sum all non-coinbase fees in
   zatoshis (`F`). The fee bundle records `F`. Under NU8 the miner gets
   the miner subsidy plus `F - floor(6 * F / 10)`. Update value pool deltas.
3. Decode the address for the target network. After the legacy outputs,
   encode zero PQ inputs and one PQ output using CompactSize counts.
   The 42-byte output contains the amount in zatoshis (8 bytes, little-endian),
   format `00`, Bonsai scheme `01`, then the receiver's 32 commitment bytes
   unchanged. Omit any legacy `scriptPubKey` for this output.
4. Recompute the coinbase transaction ID and authorization digest, then the
   transaction Merkle root and authorization data root in block order.
   Rebuild `blockcommitmentshash` from `defaultroots.chainhistoryroot` and
   the new authorization data root. Check the final block size.

See Zakura's [coinbase builder](../crates/zakura-rpc/src/methods/types/transaction.rs)
and [header root calculation](../crates/zakura-rpc/src/methods/types/default_roots.rs).

## Verify your setup on Testnet

1. Decode the final coinbase. Check the PQ output's commitment against the
   pool address and its amount against the expected reward. A valid block
   can still pay the wrong address.
2. Call Zakura's `getblocktemplate` with
   `[{"mode":"proposal","data":"<full serialized block hex>"}]`.
   Expect `result: null` and no RPC error. This skips proof of work.
3. Mine and send the solved block to `submitblock`. Once accepted, call
   `getblock` with `["<block hash>", 2]` and verify `tx[0].pqvout` against
   the expected `commitment` and `valueZat`. Use its `n` for accounting.
   PQ output numbering starts after all legacy outputs.
4. At 100 confirmations, call the wallet's `z_shieldcoinbase` with
   `["<PQ-only address>", "<pool Orchard address>", null, 1]` to shield
   one reward into Ironwood. Confirm the balance before paying workers.
   Mainnet and public Testnet require shielding before transparent payouts.

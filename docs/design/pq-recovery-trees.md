# Post-quantum recovery trees

A recovery tree is a second Merkle tree over notes that are already on the chain. It uses a hash that
stays collision resistant when elliptic-curve discrete logarithms become easy. The proposed
[interim post-quantum protocol](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/commitment-tree-hash.html)
needs one for each pool whose notes can be recovered, because its proofs show that a note exists by
opening a path in such a tree.

This document defines the trees that the Zakura prototype builds for the Sapling, Orchard and Ironwood
pools, and how the node keeps them. The prototype changes no consensus rule on Mainnet or Testnet.

## 1. Why the existing trees are not enough

The Sapling note commitment tree is hashed with a Pedersen hash. The Orchard and Ironwood trees are
hashed with Sinsemilla. Finding a collision in either is as hard as finding a discrete logarithm. An
adversary who can do that can build a path to a note that was never on the chain, and spend it.

The commitments themselves are public, so any node with the block bodies can hash them again.

**The invariant.** Leaf `i` of a recovery tree describes the same note as leaf `i` of the pool's
original tree, and every node that has the same chain computes the same root.

## 2. Tree construction

All three trees use BLAKE2s with a 32-byte digest, no key, and an 8-byte personalization. This is the
construction in the recovery circuits of [Common](https://github.com/zakura-core/common), which have
to recompute the same roots. All three trees are on Common's main branch, at commit
[`a094573`](https://github.com/zakura-core/common/commit/a09457376d674e8e9a256c4ade6f654d308b4ce2):

- Ironwood: [common#1024](https://github.com/zakura-core/common/pull/1024).
- Orchard: [common#1008](https://github.com/zakura-core/common/pull/1008), and
  [common#1043](https://github.com/zakura-core/common/pull/1043), which adds `rho` to the leaf.
- Sapling: [common#1013](https://github.com/zakura-core/common/pull/1013).

Below, "Common" means that commit.

The open pull request [common#1047](https://github.com/zakura-core/common/pull/1047) would give each pool
an eight-byte tag in the personalization and move the layer and the position to the salt of the hash. Every
root would change again. This document follows it once it is merged.

The personalization is the address of the hash: where in which tree it is. So no two hashes in the trees have
the same one.

| Bytes | Field | Value |
| --- | --- | --- |
| 3 | pool | `STS` for Sapling, `STO` for Orchard and `IRW` for Ironwood, in ASCII |
| 1 | layer | `0xff` for a leaf. For a node, its level: 0 for the parents of leaves, then 1, and so on |
| 4 | position | the position of the leftmost leaf below the node, as a little-endian integer. For a leaf, its own |

| Hash | Input |
| --- | --- |
| Leaf | the leaf contents in section 3 |
| Node with two children | left child, then right child (64 bytes) |
| Node without a right child | left child (32 bytes) |

The leftmost leaf below the node at level `l` above the leaf at position `p` is at `p` with its low `l + 1`
bits cleared.

A tree fills from the left. A node exists only if there is a leaf below it, so a node can lack a right child,
but never a left one. **There are no hashes of empty subtrees.** The root is always the node at the full depth
of the tree, even if most nodes on the way to it have one child. In a path, the sibling of a left child can be
missing, and the sibling of a right child can't.

**An empty tree has no root.** So a block before the first note of a pool has no recovery root for it, and is
no anchor. A pool that closes without a note has no final root, and there is nothing in it to recover.

| | Sapling | Orchard | Ironwood |
| --- | --- | --- | --- |
| Depth | 27 | 27 | 32 |
| Capacity | 134,217,728 | 134,217,728 | 4,294,967,296 |
| Mainnet notes at height 3,711,500 | 74,014,031 | 50,491,684 | 1,717,948 |

The Sapling and Orchard depth is the one used by the circuit models. It is not final. The original trees
have depth 32, so a valid block may not fit in a recovery tree. Section 5 says what the node does then.

### Differences from the published book

The shape of the tree is the one in the book: every hash has its own address, and a node without a right child
is hashed from its left child alone. The leaves hold the same bytes (section 3). Three things differ, as in
Common:

- **Hash.** The book specifies BLAKE3. This prototype has BLAKE2s-256.
- **Address.** The book puts it in the 32-byte key of the hash. Here it is in the personalization, which only
  has 8 bytes, so it is encoded in another way.
- **Empty tree.** In the book its root is the empty byte sequence. Here it has none.

So the roots differ from the ones that the book defines. The two have to agree before any activation.

Nothing in a tree tells which hash made it. So the source code gives the hash, the leaves and the encoding of
section 5 one name together, `RECOVERY_TREE_CONSTRUCTION`, which changes with any of them. Whatever stores a
tree stores this name too, and a tree with another name is never used.

## 3. Leaves

Leaves are appended in block order, then transaction order within the block, then output or Action order
within the transaction. This is the order of the original trees.

Until a tree stops growing (section 4), every output counts, including dummy outputs, outputs of zero
value and coinbase outputs. So does every Action with outputs disabled, because the original tree appends
its commitment too. Skipping one would shift every later position. The Sapling nullifier depends on the
position, so a shifted tree would also break recovery of the notes after it.

### 3.1 Sapling

116 bytes, from each Output description in transactions of version 4 and later:

| Bytes | Field |
| --- | --- |
| 32 | `cmu`, as encoded in the transaction |
| 32 | `ephemeralKey`, as encoded in the transaction |
| 52 | the first 52 bytes of `encCiphertext` |

### 3.2 Orchard

148 bytes, from each Orchard Action in transactions of version 5 and later:

| Bytes | Field |
| --- | --- |
| 32 | `cmx`, as encoded in the transaction |
| 32 | `rho` of the new note: the `nullifier` field of the same Action, as encoded in the transaction |
| 32 | `ephemeralKey`, as encoded in the transaction |
| 52 | the first 52 bytes of `encCiphertext` |

The first 52 ciphertext bytes hold the encrypted lead byte, diversifier, value and note seed. A recovery
proof decrypts them inside the circuit. An old note commitment alone no longer fixes the value and
recipient of its note once discrete logarithms are easy, and the ciphertext was fixed when the note was
made.

The recovery proof computes the note commitment again from the fields of the note, and `rho` is one of them.
It is not in the ciphertext, but the Action has it next to the commitment. The nullifier of the note depends
on it too. So the leaf holds it, and a proof has to use that value.

These Sapling and Orchard leaves are the ones that the book defines. The rest of the ciphertext is not in
them, because no recovery proof reads it.

### 3.3 Ironwood

64 bytes, from each Ironwood Action, from the activation of NU6.3:

| Bytes | Field |
| --- | --- |
| 32 | `cmx`, as encoded in the transaction |
| 32 | `rho` of the new note: the `nullifier` field of the same Action, as encoded in the transaction |

The ciphertext is not needed: Ironwood derives the commitment randomness from the whole note, so the
commitment still fixes the value and recipient.

Recovery transactions would make their new notes in an Ironwood JoinSplit, where `rho` of an output is the
nullifier of the input with the same index. A recovery from Sapling or Orchard makes no notes itself. None
of these has a transaction format yet, so the prototype only reads Actions.

## 4. When a tree stops growing

The Ironwood tree grows with every Ironwood Action, and has a root for the end of every block.

The Sapling and Orchard trees stop at a **closure height**: the first block that must not create a note
in that pool. The recovery tree holds the notes of every block below the closure height and nothing after
it, so a closed pool has exactly one final recovery root.

Notes made after closure must be left out even if their value appears to be zero. The proof system that
shows a zero value is the one that an adversary can forge, as
[the book explains](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/recovery-security.html).

Today neither pool is closed in this sense. Both reject net deposits, but transfers within a pool still
create notes. Closure needs two new rules:

- **Sapling:** a transaction has no Sapling outputs.
- **Orchard:** the `enableOutputs` flag of the Orchard bundle is not set.

Closure must come before anyone can find discrete logarithms. After that point an adversary can create
notes with forged value, and a tree that is still growing would include them.

**Closure is only half of what recovery needs.** Consensus must also stop accepting the pool's old proofs
and signatures before they can be forged. The book requires this for
[Sapling](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/sapling-recovery.html) and for
[Orchard](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/orchard-recovery.html). Without
that **cutoff**, an adversary could forge spends until the pool is empty. It could also publish the
nullifiers of other people's notes, and their recovery would then be refused as a double spend. The cutoff
is a separate consensus rule and is out of scope for the prototype.

Existing notes stay spendable after closure until that cutoff, with payments and change going to Ironwood.
After it, only a recovery proof could spend them.

An Orchard spend is an Action, and every Action carries an output commitment, even when outputs are
disabled. So **the original Orchard tree keeps growing after closure**, and classical spends keep using
it until the cutoff. Only the recovery tree is frozen.

Closure is not the emergency pool freeze in `ShieldedPoolFreezes`. A freeze rejects every use of a pool,
including withdrawals.

No closure height is chosen for Mainnet or Testnet. The prototype sets one on Regtest only.

## 5. How a node builds the trees

One operation, "append the leaves of this block", serves every pool and every path below. It reads the
block body. It never reads the original trees, because checkpoint sync
[does not build them](verified-commitment-trees.md) below the last checkpoint.

The state of a tree is its frontier: the last leaf and the completed subtrees to its left. That is enough
to append and to compute the root. The node does not store every tree node.

Each stored frontier records the height and hash of the block that it follows. The node appends a block
only if that recorded block is its parent. A closed tree has nothing more to append, so its final frontier
serves every later height.

A frontier cannot undo an append. So the node keeps the frontier after each non-finalized block, for each
competing chain, and drops the frontiers of the blocks that a reorg removes. The
[existing trees](../../crates/zakura-state/src/service/non_finalized_state/chain.rs) work the same way.

An operator can also remove finalized blocks, with `zakurad rollback-state`. A
[rollback](../../crates/zakura-state/src/service/finalized_state/zakura_db/rollback.rs) to height `H`
deletes the recovery roots and frontiers above `H`. The tree then continues from the stored frontier at
`H`. If there is none, the tree is unavailable until it is rebuilt.

| Node | How it gets the trees |
| --- | --- |
| Syncs from genesis | Appends each block as it commits it, during checkpoint sync too |
| Has the block bodies | Replays them in the background, then hands over to the block writer |
| Pruned the block bodies | Imports a frontier, then replays the bodies after it |

A replay needs every body that it has not read yet, so pruning must not overtake it.

**A recovery tree never affects whether a block is valid.** If a block does not fit in a tree, or its body
is missing during a build, that tree stops at the previous block and the node reports it as unavailable.
The node still commits that block and the blocks after it. It never continues a tree past a block that it
left out, because every later root would be wrong.

The original nullifier sets are unchanged. A note that was spent before recovery stays spent.

### 5.1 Stored roots and valid anchors

A **stored root** is a record that the node keeps. It stores the Ironwood recovery root at the end of every
block, starting at the first height where it has a tree with notes, and the final root of each closed tree.

A **valid anchor** is a root that a recovery proof may refer to. The
[book's rule](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/commitment-tree-hash.html)
depends on the chain, not on what a node has stored:

- **Ironwood:** the root at the end of the block preceding the activation of recovery, or of a later block.
  That block must come before the transaction's own block. A block before the first note has no root, so it
  adds no anchor.
- **Sapling and Orchard:** the final root only. Before closure there is no valid anchor. After it, there is
  still none if the tree has no notes.

Nodes may hold different older roots, because a node that imported a frontier lacks the ones before it.
But every node that will check anchors must have every Ironwood root from the block preceding activation
on. So its imported Ironwood frontier must be at or below that block.

The prototype has no recovery transactions, so it checks no anchors.

### 5.2 Importing a frontier

No block header commits to a recovery root, so the chain cannot authenticate an imported frontier. The
node takes one only from its own release, or from a file that the operator supplies for testing. It never
accepts one from a peer. Any archive node can reproduce it.

An imported frontier carries its network, block height, block hash and leaf count. The node refuses it if
the network is different, if the hash is not that of its own finalized block at that height, or if the
leaf count does not match the frontier. This catches a wrong file. It does not prove that the contents are
right.

A replay from a frontier at height `H` starts with the body of block `H + 1`. So `H` can be at most one
below the lowest height whose body the node still has. A closed tree no longer changes, so for a closed
pool any `H` from one below the closure height on will do, whatever bodies the node has.

A pruned node keeps 10,000 blocks by default, which is about 2.9 days at the 25 second block spacing of
NU7. For a tree that still grows, a frontier that ships in a release is often older than that when the
node first uses it. Such a node must sync again from genesis, unless it was set to keep the bodies from
the frontier onward.

## 6. Test vectors

These were computed with Python's `hashlib`, independently of the Rust implementations.

In the five-leaf trees, every byte of leaf `i` has the value `i`, for `i` from 1 to 5. The other values are
for the Ironwood leaf with the bytes `00` to `3f`.

| Tree | Value | Digest |
| --- | --- | --- |
| Ironwood | that leaf at position `0x81234567` | `8d0d497995654d74bc832d62c38c6101af3aa7f5dc918f4468c592dc64379635` |
| Ironwood | the level 0 node above that leaf, with 32 zero bytes as the left child and that hash as the right child | `a655ddc70a0b4d848960bd4e2b618af3c3c2297450df153d37f443d7b5fa19d0` |
| Ironwood | root with only that leaf, at position 0 | `f58016d850100e6615093218a04665b03ad44d835de1d1c48bf52dab22254be2` |
| Sapling | the leaf hash described below | `1133eee8f8781d1ed34a929c13046c44f0bcac9aa0194ea12aeebd7287a93403` |
| Orchard | the leaf hash described below | `cf23b49edc4051b9ca433bdbd662865c171e92747432e13721eea5961141f3ac` |
| Ironwood | the leaf hash described below | `e43c373ebdde30108d6affb20aa6c8506b95cffc5910038a6bc4bfc4e46acc01` |
| Ironwood | five-leaf root | `2c854a9ca9c163d34de2bbccff15f856c94268c28aa0d6d5b37327476ab8b7c0` |
| Orchard | five-leaf root | `926108b892d76e16af4a275b9f88b619b5f2e4353ff0810395f6c537aea7ef06` |
| Sapling | five-leaf root | `d77de3d6b1e7758929463f7815afbd44287453caf26320d418f17cc86704373c` |

The first three also appear in Common's tests of the Ironwood tree, and the Orchard five-leaf root in its
tests of the Orchard tree. The leaf hashes are for a leaf at position 5 whose bytes count up from `00`: to
`73` for Sapling, to `93` for Orchard and to `3f` for Ironwood.

In the trees below, each leaf repeats the 4 little-endian bytes of its position, up to the length of a leaf.

| Tree | Leaves | Root |
| --- | --- | --- |
| Ironwood | 1 | `84ff9c378b2a0340c67b93225a2333139ea4c07b74a25e4a155b32363beda504` |
| Ironwood | 2 | `db0968fc1aeb90acfaac8c2354bb0cceedfa7470c707abc36984c7f7e55b23db` |
| Ironwood | 3 | `82e18b7a6f70276dc03454d80a2c152372bf109bb57b26fe543748223a815e82` |
| Ironwood | 5 | `ea6c0e05452d82bbb2511208bc20de1df1161d806a726c55d58cec67e8a9a29e` |
| Ironwood | 8 | `3bf7c3a616ca9d01ea8af04b75408b301f51213ad3810c5751a45e48ceea050e` |
| Ironwood | 13 | `d7b4ecf47efa4ac71d888832bf0462f097b74b6e34cf04b290c94522b7085268` |
| Orchard | 1 | `2fdf2bb3a62c1ae9e593684c736c1fdd61224af26bdf6af3c9ce105dfdd6fbcc` |
| Orchard | 2 | `8844c4e2aa2ca35bbcc0c3094ea0df75ad24b9e257c233911c16f440d1c4de42` |
| Orchard | 3 | `5d89fb24faa175cf8e3ee6e0c7c1a2583428edc2f3363b2c0a57cdf83c21ef95` |
| Orchard | 5 | `c02571f4ddefd8a7d0781fa4d2cacb7b345178e968e8481a05d1cfc1ae7af8f3` |
| Orchard | 8 | `8c2ca6edcf613e187870b3a3994c924a66d4289fc8f5ea5887fb96288d02b804` |
| Orchard | 13 | `ada3903b061e2c5f068776748a29c323f6182005253ee0b8ceba493a7fe01f0e` |
| Sapling | 1 | `4377275f12d0bd99c0d7664712b8be483ad1b84df858cd18b91bae7e3855d285` |
| Sapling | 2 | `db0500696605c3e077346660213bf5ae67b68c5a651ad6a44d3160d748b31bec` |
| Sapling | 3 | `608f5e4c7c4ecea98e684bd41d57176ff06c937f4211edc77559cfbb0463dddc` |
| Sapling | 5 | `201f88c51a91033b46f5c16c8690e6b93d9186577fc466d5e7c426fb064670b2` |
| Sapling | 8 | `3f99a10b86ad6d3ca8c6acfe5f734dff669a9939141ea4b1322530201f22ec7e` |
| Sapling | 13 | `0e78ee4ecdbf798aaf848a7c735fde1c1601ba4dd37cef1aca37e6adf9344f6d` |

The path of the leaf at position 9 in the trees with 13 leaves has these siblings. It has none from level 4 on.

| Tree | Level | Sibling |
| --- | --- | --- |
| Ironwood | 0 | `3d5efbbd0371adbf4d99f949a77c7e9d760e508c79eda205e7197613c9faf901` |
| Ironwood | 1 | `1a6e225f13bc67830462a2654ee4b7e2b6ad0a008c4e8463e58946ae2d26c5ec` |
| Ironwood | 2 | `f085229aa0ea3e211e6c65094648bc4ec31c94f8b9a6620673c11903ac4f40d6` |
| Ironwood | 3 | `b14e9829ea1d93ff9453e0734ab0ab6032f06805e36c46647b4a1235e5e047ab` |
| Orchard | 0 | `f15f9db8d1b9ce61ce5e6cbb6d18fa2c81c7299708f7daa581e2763101f5a720` |
| Orchard | 1 | `8adef0456b719faf684ef02cb70d74a2a3e25624cbcd00df8a17b9c8092c996a` |
| Orchard | 2 | `b7543825d9cca064877a08fd4edd008aad2ac625fb11684434ebacb07ead00fb` |
| Orchard | 3 | `5a5532441919d69a961306ec7930e749fdc4a30575ccdca88a46a3db7546edfb` |
| Sapling | 0 | `f8c5a26c4d2613849f5f70ea79ddb5ce15a79174e862f0323c2228f4122e6fc6` |
| Sapling | 1 | `e23e1f41360a6f6827b66440828060584d3790135efd5b4e4e295a66600c4018` |
| Sapling | 2 | `24448ea4a79834e3074e61d245ef56a9e3da47bf0380d5c6ea6cc3d97d94a8a4` |
| Sapling | 3 | `324689c83f6dbb2d74daa2c0c57de533da50e8af39fd73cfe1e46bdc5143a738` |

## 7. Out of scope

- **Sprout.** [ZIP 2003](https://zips.z.cash/zip-2003) disabled Sprout spending at NU7 by prohibiting
  version 4 transactions. The funds were not burned, and the ZIP leaves later recovery open. The notes
  are fixed in the chain history, so a Sprout tree can be added later.
- The cutoff after which consensus refuses a pool's old proofs and signatures (section 4).
- A transaction format for recovery, and its activation on any public network.
- Serving Merkle paths to wallets.

## 8. Open questions

1. When will the book and Common agree on one tree hash? The choice of BLAKE2s still needs a protocol review.
2. Which heights close Sapling and Orchard, and in which network upgrade? When is the cutoff for each?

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

All three trees use BLAKE2s with a 32-byte digest, no key, an 8-byte personalization and an 8-byte salt. This
is the construction in the recovery circuits of [Common](https://github.com/zakura-core/common), which have
to recompute the same roots. All three trees are on Common's main branch, at commit
[`45a1034`](https://github.com/zakura-core/common/commit/45a1034671451cebba97dc20b7e558d638e14b7c):

- Ironwood: [common#1024](https://github.com/zakura-core/common/pull/1024).
- Orchard: [common#1008](https://github.com/zakura-core/common/pull/1008), and
  [common#1043](https://github.com/zakura-core/common/pull/1043), which adds `rho` to the leaf.
- Sapling: [common#1013](https://github.com/zakura-core/common/pull/1013).
- The hash of all three: [common#1047](https://github.com/zakura-core/common/pull/1047).

Below, "Common" means that commit.

The personalization is the tag of the pool, in ASCII:

| Pool | Personalization |
| --- | --- |
| Sapling | `ZcashSAP` |
| Orchard | `ZcashORC` |
| Ironwood | `ZcashIRW` |

The salt says where in the tree the hash is:

| Bytes | Field | Value |
| --- | --- | --- |
| 4 | layer | 255 for a leaf. For a node, its level: 0 for the parents of leaves, then 1, and so on |
| 4 | position | the position of the leftmost leaf below the node. For a leaf, its own |

Both are little-endian integers. The tag, the layer and the position are the address of the hash, and no two
hashes in the trees have the same one.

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
- **Address.** The book puts it in the 32-byte key of the hash. Here it is in the personalization and the salt,
  which have 8 bytes each, so the pool has a shorter tag.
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

In the five-leaf trees, each field of a leaf repeats one byte. In leaf `i`, for `i` from 1 to 5, that byte is
`i` for the commitment, `i + 1` for `rho`, `i + 2` for the ephemeral key and `i + 3` for the ciphertext. The
first three values are for the Ironwood leaf with the bytes `00` to `3f`.

| Tree | Value | Digest |
| --- | --- | --- |
| Ironwood | that leaf at position `0x81234567` | `d6ec819be28e172447557fa3650dec9da22857147fe6bc8ec8134d65b10d2c2d` |
| Ironwood | the level 0 node above that leaf, with 32 zero bytes as the left child and that hash as the right child | `95711ad8159565d79663a5ad75aca7478a5a3ff43199e6fd23eb5168a041d7ec` |
| Ironwood | root with only that leaf, at position 0 | `74e1cbf6dcdb41fae8043b29f7e0a32a6fb4901bfe114e2ce8cce810bb749d32` |
| Sapling | the leaf hash described below | `a0d26b3df33c766144b87d2a00f327d23aadec0bcc2ee1c02d9815dff0424368` |
| Orchard | the leaf hash described below | `395f74fd0a2730cb911e278577bf4de9b907cad28258c2230e1e6d2765e6f08d` |
| Ironwood | the leaf hash described below | `4264a9f7475f85445e1118741e598934c07968ae260787edad918aaaf6731f9f` |
| Ironwood | five-leaf root | `07995cb335b79d227f2a824345d098fa7d0504373058a5f97e6e75e8636ae76f` |
| Orchard | five-leaf root | `c5ad5947fcf94b4968fbf3d31b98be3e770653696ef99dbeb00789dda7b4058d` |
| Sapling | five-leaf root | `506fad05f10acbec9e45d43bf286d7f7c6cbaba4a63f4ebe3bbd85651c9d3961` |

The first three also appear in Common's tests of the Ironwood tree, and the Orchard and Sapling five-leaf roots
in its tests of those trees. The leaf hashes are for a leaf at position 5 whose bytes count up from `00`: to
`73` for Sapling, to `93` for Orchard and to `3f` for Ironwood.

In the trees below, each leaf repeats the 4 little-endian bytes of its position, up to the length of a leaf.

| Tree | Leaves | Root |
| --- | --- | --- |
| Ironwood | 1 | `8045ab19549263ba9a2222be924de4271d57e00eedec4069572437acbe621bcb` |
| Ironwood | 2 | `318ca55889b163aafb6d8cc1824fa08cc2096e388d9b96d06c615d47443b34b0` |
| Ironwood | 3 | `ebe002825faa7a6a3855474722fa169c245490175cab1380e4bb5503edd66607` |
| Ironwood | 5 | `3c3cc9c908e1d9609c6342ef2b62c803c8b788dd38dba506634147291b743e98` |
| Ironwood | 8 | `bf662f940a9b67649eefb3c94d880f82b871c73abeb0c41992701ad71b0d261b` |
| Ironwood | 13 | `83f856791d4ea6a8bc4a71c39a7b57feb8f4bdfc928eccda7150e6752c197653` |
| Orchard | 1 | `18a0aba6fe6cb738a40ce2d2a209444ff0016078f637436d270f6e3cd9b82895` |
| Orchard | 2 | `a55b6eabf26e364b002fed30b251e00a586f9531767e3befa181a7158b2c4a3c` |
| Orchard | 3 | `810fe8be48226e5321e4d1686e98d829d5f6911a507e85e0d201ba935517cb69` |
| Orchard | 5 | `2da5ee690f53ca5dc1995c7d28abd0a49c792acdd5c532ec821d500881d3bda5` |
| Orchard | 8 | `de2602ac58cef2d4c3952d1ef50324eb3ecae0c010de233c3b41563717066eaa` |
| Orchard | 13 | `444466b072986106297845910519b487446ac67c8109ef4d1cb499c3501923f6` |
| Sapling | 1 | `af4b21ed9e276a89f4ec2034104ca0acb26a5ab949ae8212553c972d7828c128` |
| Sapling | 2 | `894dd7025a14072aad225fc31f3569029fa39ee3fbedd4df3f394aa300275e78` |
| Sapling | 3 | `6a7763c9390e31131db60f6cb63d172f15c4abc0c41a980544fe2b762294b3c8` |
| Sapling | 5 | `b96cb6389213991b796ec9da97f87f961c7bc849e868c0dc9657605aa71faf6d` |
| Sapling | 8 | `6c55490f8133e4f7152f587b78b75efae1ee4ea2df1092cbedaeaa460687b7a2` |
| Sapling | 13 | `b16f3f8fe1fafe2ab55730cb7c3a670f78e2682da55bd51642d2ec4180b17625` |

The path of the leaf at position 9 in the trees with 13 leaves has these siblings. It has none from level 4 on.

| Tree | Level | Sibling |
| --- | --- | --- |
| Ironwood | 0 | `6cd45457e7ed7aed0e6fd3ccc48e2f7a3af6c72447e5f80e5c5697581d8b7004` |
| Ironwood | 1 | `ac662ee46b9441b8ed1ef7186e360e44cbdaa2956747c72d24d90456716c019b` |
| Ironwood | 2 | `022d1ca27bee349552686f783375fd0dbf9a178d3b66902434d4ce72cd891aa6` |
| Ironwood | 3 | `fd35ba3f8d7be38ba71d130afaa5d8a42cc14953551f0902b9567299ecd54c8d` |
| Orchard | 0 | `011833dc15feb71ae711394c162b0d33e5e03b745a9f76dc083cc0df0b597a6a` |
| Orchard | 1 | `0cb14112b80c7b10bac3bce38542f003783bf99ba91ed8cf71e8c175a89e2b5f` |
| Orchard | 2 | `7e78eb93b57de9d3c4b895221882f92da397eeb4a4b6784f52e793cf9be522d0` |
| Orchard | 3 | `bd475f4bfb0e55ecc32c620eb14699701a9071a45674687541aef79806648c85` |
| Sapling | 0 | `467c497661dd20e453d9c621bbc097e9c4d7afc3f5fe4011d1616d2aa82e9ba1` |
| Sapling | 1 | `8a6c3cc291cb967222d9e9289851662b0d5a093a6501ae5851778c79f907821a` |
| Sapling | 2 | `baf297ae36496549f6d6e6234b2bcc373cbecff1221abe6ee4f650dd2d29fcae` |
| Sapling | 3 | `4d33ea8dbd8cd9c0bca49b88f634e15d138ed0feb4764b4b8cb6fee9cceb8dc6` |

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

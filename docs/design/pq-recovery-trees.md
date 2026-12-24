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
to recompute the same roots. Only the Ironwood tree is on Common's main branch. The other two are in
open pull requests that are not merged:

- Orchard: [common#1008](https://github.com/zakura-core/common/pull/1008), at commit
  [`ac715b6`](https://github.com/zakura-core/common/commit/ac715b686e5ac942bafca0ccd4e555ec1c455952).
- Sapling: [common#1013](https://github.com/zakura-core/common/pull/1013), at commit
  [`5d0a82d`](https://github.com/zakura-core/common/commit/5d0a82dec4c875d184f81371ab8e3a19f88dd51c).

Below, "Common" means these versions.

| Hash | Personalization | Input |
| --- | --- | --- |
| Leaf | `<pool>Leaf` | the leaf contents in section 3 |
| Empty leaf | `<pool>Empt` | nothing |
| Node at level `l` | `<pool>Nod` followed by the byte `l` | left child, then right child (64 bytes) |

`<pool>` is four ASCII bytes: `STS1` for Sapling, `STO1` for Orchard and `IRW1` for Ironwood. Level 0
holds the parents of leaves.

A tree fills from the left. Where a node has no right child yet, the root of an empty subtree of that
height stands in for it. The root of an empty subtree at height 0 is the empty leaf hash, and at height
`l + 1` it is the level `l` node hash of two empty subtrees of height `l`.

| | Sapling | Orchard | Ironwood |
| --- | --- | --- | --- |
| Depth | 27 | 27 | 32 |
| Capacity | 134,217,728 | 134,217,728 | 4,294,967,296 |
| Mainnet notes at height 3,711,500 | 74,014,031 | 50,491,684 | 1,717,948 |

The Sapling and Orchard depth is the one used by the circuit models. It is not final. The original trees
have depth 32, so a valid block may not fit in a recovery tree. Section 5 says what the node does then.

### Differences from the published book

The book specifies keyed BLAKE3, with the pool, level and position of every node in the key, and hashes a
node without a right child from its left child alone. This prototype follows Common instead, so its roots
differ from the ones that the book defines. The two have to agree before any activation.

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

116 bytes, from each Orchard Action in transactions of version 5 and later:

| Bytes | Field |
| --- | --- |
| 32 | `cmx`, as encoded in the transaction |
| 32 | `ephemeralKey`, as encoded in the transaction |
| 52 | the first 52 bytes of `encCiphertext` |

The first 52 ciphertext bytes hold the encrypted lead byte, diversifier, value and note seed. A recovery
proof decrypts them inside the circuit. An old note commitment alone no longer fixes the value and
recipient of its note once discrete logarithms are easy, and the ciphertext was fixed when the note was
made.

The published book also puts a digest of the remaining ciphertext bytes in these leaves. The open draft
[pqzcash#87](https://github.com/zcash/pqzcash/pull/87) removes it, and so does Common. This prototype
does the same.

### 3.3 Ironwood

64 bytes, from each Ironwood Action, from the activation of NU6.3:

| Bytes | Field |
| --- | --- |
| 32 | `cmx`, as encoded in the transaction |
| 32 | `rho` of the new note: the `nullifier` field of the same Action, as encoded in the transaction |

The ciphertext is not needed: Ironwood derives the commitment randomness from the whole note, so the
commitment still fixes the value and recipient.

Recovery transactions would define `rho` differently. In an Ironwood JoinSplit it is the nullifier of the
input with the same index. In a recovery from Sapling or Orchard it is a hash of that nullifier. Neither
has a transaction format yet, so the prototype only reads Actions.

## 4. When a tree stops growing

The Ironwood tree grows with every Ironwood Action, and has a root for the end of every block.

The Sapling and Orchard trees stop at a **closure height**: the first block that must not create a note
in that pool. The recovery tree holds the notes of every block below the closure height and nothing after
it, so a closed pool has exactly one final recovery root.

Notes made after closure must be left out even if their value appears to be zero. The proof system that
shows a zero value is the one that an adversary can forge, as
[the book explains](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/toironwood-security.html).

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

The node stores a finalized frontier for the first block of a tree, and for every later block that changes
it. The frontier at any other height is the one before it. An Ironwood frontier takes at most 1,064 bytes.
With them the node records the height and hash of the last block that the tree holds. It writes all of this
in the same database transaction as the block. It appends a block only if that recorded block is its
parent. If the recorded block is not in the node's chain, the stored tree belongs to another chain and
the node does not use it. A closed tree has nothing more to append, so its final frontier serves every
later height.

A frontier cannot undo an append. So the node keeps the frontier after each non-finalized block, for each
competing chain, and drops the frontiers of the blocks that a reorg removes. The
[existing trees](../../crates/zakura-state/src/service/non_finalized_state/chain.rs) work the same way.

An operator can also remove finalized blocks, with `zakurad rollback-state`. A
[rollback](../../crates/zakura-state/src/service/finalized_state/zakura_db/rollback.rs) to height `H`
deletes the recovery roots and frontiers above `H`. The tree then continues from the last frontier at or
below `H`. If there is none, the node builds the tree again from its stored blocks. A tree that had already
stopped below `H` does not change, and the node adds the blocks that it misses. A closed tree keeps its
final frontier unless `H` is below the block that the frontier follows.

| Node | How it gets the trees |
| --- | --- |
| Syncs from genesis | Appends each block as it commits it, during checkpoint sync too |
| Has the block bodies | Replays them in the background, then hands over to the block writer |
| Pruned the block bodies | Imports a frontier, then replays the bodies after it |

The background replay and the block writer never add to the finalized tree at the same time. The replay
starts with the node, and only if more than 100 finalized blocks are missing. It saves its progress with
every 100 blocks, and a restart continues from there. While it runs, the block writer commits blocks
without adding them. When 100 blocks are left, the replay ends for good. With the next block that it
finalizes, the block writer adds those blocks too, in the same transaction. Then it gives every
non-finalized chain its frontiers, by replaying the blocks of that chain. That happens once, and a chain
has at most about 1,000 blocks that are not final.

A read-only node that follows the database of another one never writes the finalized tree, and a chain that
it created before that tree was complete does not get its frontiers later. Nothing reads them there yet.

A replay needs every body that it has not read yet, so pruning must not overtake it. While the replay
runs, the node does not prune a block that the replay still needs. That includes an archive node that is
switched to pruned storage during checkpoint sync: it keeps its old bodies, and stores new ones, until the
replay has read them. It does not help a node that was already pruned during checkpoint sync, because
that node never stores the bodies of old blocks. Such a node must build the trees from the start.

The offline command `zakurad prune-state` does not check for a replay that has not finished, and deletes
bodies that it still needs. The replay then stops at the first missing body, and the tree stays
unavailable. So let the replay finish before you run the command.

Metrics show the last block that the finalized tree holds, how many finalized blocks it is behind, and
whether it is ready, which means that it holds the finalized tip. The node reports them when it starts and
after each write. While the tree is empty, its height is 0.

**A recovery tree never affects whether a block is valid.** If a block does not fit in a tree, or its body
is missing during a build, that tree stops at the previous block and the node reports it as unavailable.
The node still commits that block and the blocks after it. It never continues a tree past a block that it
left out, because every later root would be wrong.

A stored body that is there but can't be decoded means that the database is damaged. In the background
replay, that also only stops the tree, at the last block that was saved. If the block writer finds it in
the last 100 blocks, it panics, as it does for every other damaged row that it reads. The node does not
hide this, because the damaged block is one that it also has to serve. The operator can turn the trees off
to go on without them, but has to sync the database again to repair it.

The original nullifier sets are unchanged. A note that was spent before recovery stays spent.

### 5.1 Stored roots and valid anchors

A **stored root** is a record that the node keeps. It stores the Ironwood recovery root at the end of every
block, starting at the first height where it has the tree, and the final root of each closed tree. A root
that several blocks in a row end with is stored once, with the height of the first of them.

A **valid anchor** is a root that a recovery proof may refer to. The
[book's rule](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/commitment-tree-hash.html)
depends on the chain, not on what a node has stored:

- **Ironwood:** the root at the end of the block preceding the activation of recovery, or of a later block.
  That block must come before the transaction's own block.
- **Sapling and Orchard:** the final root only. Before closure there is no valid anchor.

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

A replay from a frontier at height `H` starts with the body of block `H + 1`. So `H + 1` must be at or
above the lowest height whose body the node still has. A closed tree no longer changes, so for a closed
pool any `H` from one below the closure height on will do, whatever bodies the node has.

A pruned node keeps 10,000 blocks by default, which is about 2.9 days at the 25 second block spacing of
NU7. For a tree that still grows, a frontier that ships in a release is often older than that when the
node first uses it. Such a node must sync again from genesis, unless it was set to keep the bodies from
the frontier onward.

## 6. Test vectors

These were computed with Python's `hashlib`, independently of the Rust implementations. In the five-leaf
trees, every byte of leaf `i` has the value `i`, for `i` from 1 to 5.

| Tree | Value | Digest |
| --- | --- | --- |
| Ironwood | empty leaf | `85ea2dd1bbd917791b7b431dc34cc87755ec23feb0f2a340a1c32d30a1e8f79b` |
| Ironwood | root of the empty tree | `19c1e0a1e4c400958e0fb00d966678e4df13fb8b0fc1b1aad21245fa5ee3a0fc` |
| Ironwood | leaf hash of bytes `00` to `3f` | `8f587669c6727ac1e4172ffb92f33d939f29b58b5b6eef894dc9dbceb035aa51` |
| Ironwood | root with only that leaf | `cb5686c60a828ed647b6b3d00821bfb6acfcb81e59c861f1cf06296838b30b91` |
| Ironwood | five-leaf root | `2c02a45e458c422a410f18f81387da55d090b54054defc7aee239bc28db6f11f` |
| Orchard | empty leaf | `2316c764dcce05c16fe333d819769eed9f5ee9c09fb6856f38ce70c07af1eb2c` |
| Orchard | root of the empty tree | `8ea89b2f9b9659de1c540e3f4ca63663646d347922f9478de3ca0523c8397117` |
| Orchard | five-leaf root | `254521b173de6bfd9675ca03412f9a22f5a3ecde1c27e3d95754656e956cef54` |
| Sapling | empty leaf | `d2383767e5ae86d57673471bf7ebf154b4b122b1c4786791979c64d057a66997` |
| Sapling | root of the empty tree | `fd9acedd92e1a5837d02e6cd1747eb3b344ae7ba009c9c55519598502245a67d` |
| Sapling | five-leaf root | `07248ef38bc847654a00dcd1baef9c1dea77ac07a0328130e0860443e9e366a8` |

The Ironwood values other than its five-leaf and empty-tree roots, and the Orchard five-leaf root, also
appear in Common's own tests. Common does not build a Sapling or Orchard tree without leaves, so the roots
of those two empty trees follow from the rules in section 2, not from Common.

## 7. Out of scope

- **Sprout.** [ZIP 2003](https://zips.z.cash/zip-2003) disabled Sprout spending at NU7 by prohibiting
  version 4 transactions. The funds were not burned, and the ZIP leaves later recovery open. The notes
  are fixed in the chain history, so a Sprout tree can be added later.
- The cutoff after which consensus refuses a pool's old proofs and signatures (section 4).
- A transaction format for recovery, and its activation on any public network.
- Serving Merkle paths to wallets.

## 8. Open questions

1. When will the book and Common agree on one tree hash?
2. Is leaving the rest of the ciphertext out of the Sapling and Orchard leaves final?
3. Which heights close Sapling and Orchard, and in which network upgrade? When is the cutoff for each?

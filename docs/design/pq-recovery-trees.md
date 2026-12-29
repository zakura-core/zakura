# Post-quantum recovery trees

A recovery tree is a second Merkle tree over notes that are already on the chain. It uses a hash that
stays collision resistant when elliptic-curve discrete logarithms become easy. The proposed
[interim post-quantum protocol](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/commitment-tree-hash.html)
needs one for each pool whose notes can be recovered, because its proofs show that a note exists by
opening a path in such a tree.

This document defines the trees that the Zakura prototype builds for the Sapling, Orchard and Ironwood
pools, and how the node keeps them. The prototype changes no consensus rule on Mainnet or Testnet.

**What exists so far.** `zakurad build-recovery-trees` builds the trees from the blocks of an existing
database. With `state.recovery_trees`, which is off by default, the node keeps the Orchard and the Ironwood
tree as it follows the chain. Regtest and private Testnets can activate recovery under NU9.
The node checks withdrawals, key switches and Bonsai payments in the mempool and in blocks (section 5.1).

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

Key switches and Bonsai payments create Ironwood notes. Each output takes its `rho` from the input
at the same position within its own JoinSplit. A key switch has ten inputs and two outputs per
JoinSplit. Two such JoinSplits append four leaves, using nullifiers 1, 2, 11 and 12. All twenty
nullifiers count as spends, including padding. Sapling withdrawals pay a single PQ transparent output
and append no Ironwood leaves.

## 4. When a tree stops growing

The Ironwood tree grows with every Ironwood Action, and has a root for the end of every block.

The Sapling and Orchard trees **end** at a height: the first block in which no ordinary transaction can use
the pool any more. The recovery tree holds the notes of every block below that height and nothing after it,
so on each chain it has exactly one final root.

- The Sapling tree ends at the height that freezes the pool (section 4.1).
- The Orchard tree ends at the height that activates recovery (section 4.2).

From the end of its tree on, a pool must have no ordinary spends and no ordinary outputs:

- **Outputs.** The tree would miss a new note, and nobody could recover it.
- **Spends.** An adversary who can find discrete logarithms could forge spends until the pool is empty. It
  could also publish the nullifiers of other people's notes, and their recovery would then be refused as a
  double spend. So the book requires consensus to stop accepting the pool's old proofs and signatures, for
  [Sapling](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/sapling-recovery.html) and for
  [Orchard](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/orchard-recovery.html).

A tree must end before anyone can find discrete logarithms. After that point an adversary can create notes
with forged value, and a tree that is still growing would include them.

Today both pools reject net deposits, but transfers within a pool still create notes. Two draft ZIPs would
change that:

- [Closing the Sapling and Orchard pools to note creation](https://github.com/zcash/zips/pull/1582) stops
  new notes, and leaves old notes spendable.
- [The shielded pool freeze](https://github.com/zcash/zips/pull/1540) rejects every use of a pool,
  including withdrawals.

The prototype ends ordinary Sapling transactions at recovery under NU9, and a later network
upgrade does not reopen them. Recovery payments are only defined for NU9, so an upgrade after it
has to admit them again. A separate pool freeze also blocks withdrawals. Mainnet and public Testnet have no recovery activation height.

### 4.1 Sapling: a freeze

A freeze of the Sapling pool rejects every Sapling spend and every Sapling output. So the Sapling tree ends
before the freeze height if that comes first.

This has a cost. A freeze is a response to a suspected attack, and the recovery tree can be trusted only
if nobody could forge notes before the freeze. Closing the pool to new notes earlier makes that easier to
believe, so the draft ZIP on closure proposes to do so before any freeze.

A public announcement assigns the height. Operators set it in the
[consensus configuration](../shielded-pool-freeze.md), and a later release builds it in. A node refuses to
start if its configured height differs from the one built into its release. If the network does not enforce
the freeze at that height, another announcement can assign a later one. The freeze is final 1,000 blocks
after its height, if the chain with the most work has followed it until then. After that, only a network
upgrade can end it.

A recovery proof also takes value out of the pool, so a freeze blocks it too. The network upgrade that
activates recovery must therefore amend the freeze, **for recovery proofs only**. Ordinary Sapling spends
and outputs must stay banned. If the upgrade simply ended the freeze, new Sapling notes would be missing
from the recovery tree, and old proofs would be valid again.

Sapling withdrawals do not touch Ironwood. A key switch that moves Orchard notes to Ironwood needs
permission to spend from Orchard and create notes in Ironwood if either pool is frozen.

**What is built.** The node enforces a freeze, but keeps no Sapling recovery tree. `zakurad
build-recovery-trees` ends its Sapling tree at the last block before the freeze height in the consensus
configuration.

### 4.2 Orchard: the activation of recovery

The Orchard tree ends when recovery activates. From the activation height on, an ordinary transaction with
an Orchard Action is invalid, whatever its flags are. That includes coinbase transactions. The mempool and
the block templates follow the same rule. After that, only a recovery proof could spend an Orchard note.

So the tree holds the Orchard notes of every block below the activation height. The root at the end of the
block before activation, on that block's own chain, is the only valid Orchard anchor.

**Reorgs.** The block before activation may not be final yet when recovery activates. A reorg across
activation is handled like one across any upgrade height. The final Orchard root can differ between the two
branches, and a proof that refers to a root which is gone must be made again.

**The cost.** The draft ZIP on closure wants to close the pool early, so that the tree is fixed before anyone
could forge notes. Ending the tree at activation means relying on nobody forging Orchard notes until then. A
forged note from below the activation height is in the tree, and could be recovered like a real one. The main
argument of the draft ZIP goes further: a late closure can give grounds to refuse recovery altogether, and
honest holders would bear that.

An earlier closure needs more than a rule against new notes. Old notes would stay spendable, and the Action
of each such spend still adds a leaf. Only the old proofs, which can be forged, show that this leaf has no
value. So the recovery tree would also have to end at the closure height.

**What is built.** Regtest and private Testnets with their own network magic support
`recovery_activation_height`. Orchard Actions end at that height. A private Testnet that sets the
height must also set an NU9 activation height: without NU9 no recovery payment exists, so nothing
could move the Orchard notes again. When both NU9 and the configured
height have arrived, ordinary Sapling and Ironwood transactions end too, including Ironwood mining
rewards. Miners then need a transparent receiver. Only a Bonsai payment can spend a coinbase output to
a shielded output then, so a private Testnet that can reach this point must set
`allow_unshielded_coinbase_spends = true`, as Regtest always does. The node refuses the configuration
otherwise. The configured height does not change the branch ID.
As with other transaction rules, blocks up to the last checkpoint are trusted.

Pool freezes still apply to every bundle that touches the frozen pool. The transaction counts in a
pruned block cover standard bundles only. A new freeze check that must inspect a pruned block from
the recovery period needs the full block.

The height must not change on an existing chain, because the node does not check its stored blocks against a
new height. After a lower height, the chain could have Orchard notes that the recovery tree must not hold. The
node starts a recovery tree that goes past the lower height over (section 5.3).

## 5. How a node builds the trees

One operation, "append the leaves of this block", serves every pool and every path below. It reads the
block body. It never reads the original trees, because checkpoint sync
[does not build them](verified-commitment-trees.md) below the last checkpoint.

The state of a tree is its frontier: the last leaf and the completed subtrees to its left. That is enough
to append and to compute the root. The node does not store every tree node.

**What is stored.** For each of the two trees, the node stores the latest finalized frontier, with the height and
hash of the block that it follows and the hardcoded frontier that the tree started from, if any. The final
Orchard root is the only one that can be an anchor, so nothing else is stored for Orchard. Every Ironwood root
can be one. So the node also stores the Ironwood frontier of the first block in its tree and of every later block
that changes it. The frontier at any other height is the one before it. A frontier takes at most 1,064 bytes.
For Sapling the node uses a pinned root (section 5.2) or keeps the root it replayed in memory, keyed by
the last block's hash. Only an explicit recompute stores the Sapling tree (section 5.5).

**The block writer adds the blocks.** It writes the trees in the same database transaction as the block,
during checkpoint sync too. If a tree lacks earlier blocks, each commit also adds up to 100 stored ones, so
the tree catches up while the node follows the chain. That limit keeps a commit short: for each tree, 100 full
blocks take less than a second, and 100 blocks of 50 kB about 12 ms. A tree that is one year behind catches up
in about four days. A restart continues where the last commit ended. When the last Orchard block is in, there
is nothing more to append, and the tree stays complete.

**Non-finalized chains.** A frontier cannot undo an append. So the node keeps the frontiers after each
non-finalized block that belongs in a tree, for each competing chain, and drops those of the blocks
that a reorg removes. The
[existing trees](../../crates/zakura-state/src/service/non_finalized_state/chain.rs) work the same way.
So the node knows the final Orchard root of each chain as soon as the chain has the block before activation,
even if that block is not final. While the finalized tree is catching up, the chains have no frontiers. They get
them with the commit that completes the finalized tree. For a block of a non-finalized chain, the node never
answers with the finalized tree at the same height, because that can belong to another chain by then.

A read-only node that follows the database of another one never writes the finalized tree, and a chain that it
created before that tree was complete does not get its frontiers later. Until the node creates the chain again,
it reports the tree as unavailable for the blocks that are not final.

**Rollback.** An operator can remove finalized blocks, with `zakurad rollback-state`. A
[rollback](../../crates/zakura-state/src/service/finalized_state/zakura_db/rollback.rs) to height `H`
deletes the Ironwood frontiers above `H`, and the tree continues from the last one that is left. A tree without
one is deleted and starts over. That is also the case for an Orchard tree that ends above `H`, because the node
has no earlier frontier of it. A pruned node can lack the blocks for that. A tree that ends at or
below `H` does not change. If the database can't be read to find out which of these cases it is, the rollback fails
and changes nothing, because it could delete a good tree. Then the operator has to restore the state database from
a copy, or delete it and sync again. `--dry-run` makes the same check, but it can miss a file that is too damaged
to open.

**Pruning.** The node does not prune a block that a tree still needs. That includes an archive node that is
switched to pruned storage during checkpoint sync: it keeps its old bodies, and stores new ones, until the
trees have them, so its disk use grows. During checkpoint sync the switch to pruned storage is final from the
first block on, also while the node deletes nothing yet. After that it is final once the node deletes a block.
The offline command `zakurad prune-state` does not check what the trees need. So let them catch up before you
run it.

**Missing data leaves a recovery payment undecided.** During finalization, if
something prevents the next block from being added, the tree stops at the previous block, and the node logs an
error. That is the case if a stored block is missing or can't be read or decoded, if a block does not fit in
the tree, if the database can't be read to check the stored tree, or if the hardcoded frontier is refused. The
node tries again only when it restarts, so pruning goes on. The other tree is not affected.

This does not undo the block being finalized. A later payment that needs a missing root must wait
for the writer to catch up (section 5.4). Skipping a block would give every later root the wrong history.

Metrics show the last block that each finalized tree holds, how many finalized blocks it is behind, and
whether it is ready, which means that it holds the last finalized block that belongs in it. While a tree
holds no block, or waits for its frontier, its height is 0.

The original nullifier sets are unchanged. A note that was spent before recovery stays spent.

### 5.1 Stored roots and valid anchors

A **stored root** is a record that the node keeps. It stores the Ironwood recovery root at the end of every
block, starting at the first height where it has a tree with notes. A root that several blocks in a row end
with is stored once, with the height of the first of them that the node has the tree for. The final Orchard
root comes from the stored Orchard frontier. The final Sapling root comes from a pin or a replay of the selected chain.

A **valid anchor** is a root that a recovery proof may refer to. The
[book's rule](https://zcash.github.io/pqzcash/interim-pq-protocol/shielded/commitment-tree-hash.html)
depends on the chain, not on what a node has stored:

- **Ironwood:** the root at the end of the block preceding the activation of recovery, or of a later block.
  That block must come before the transaction's own block. A block before the first note has no root, so it
  adds no anchor.
- **Sapling and Orchard:** the final root only. Before the tree ends there is no valid anchor, and after that
  there is still none if the tree has no notes. The Sapling root is certain only when the freeze is final
  (section 4.1). The Orchard root is the one at the end of the block preceding activation, on the chain of the
  transaction's own block.

Nodes may hold different older roots, because a node that started from a frontier lacks the ones before it.
But every node that will check anchors must have every Ironwood root from the block preceding activation
on. So its Ironwood frontier must be at or below that block.

The node admits recovery payments only after both NU9 and recovery activate. For the mempool it
checks the best chain. For a candidate block it checks the chain ending at that block's parent.
The separate state query for an anchor and nullifiers checks the recovery height alone. It cannot
establish that the whole transaction is valid.

A tree without notes has no usable anchor. Missing tree data leaves the spend undecided.
A block with a payment that the node rejects fails with the reason for it. A block with a payment
that the node can't check yet is retried, and the node logs what it lacks.
On a network without a pinned Sapling root the node replays archived blocks through the block before
ordinary Sapling closes. It caches the result under that block's hash. A different fork at that
height requires a new replay. The replay reads every block since Sapling activated, and a node
does it again after a restart, because the result is only kept in memory. That suits Regtest and
short private Testnets. A network with a long history needs a pin. For the mempool, the state read checks the anchor and unspent notes
and returns the replayed root. The transaction worker verifies the proof after the read releases its
slot. For a block, the node verifies the proof during the state check against that block's actual
parent. With a pinned root the transaction worker verifies the proof in both cases and the state
confirms the pin. A missing or refuted pin never falls back to replay.

For a network that uses a pin, choose the Sapling freeze and recovery heights so the block with the hardcoded root is already final
when checking the first recovery block. The parent of the first recovery block must be at least
`MAX_BLOCK_REORG_HEIGHT` blocks above the root block. Otherwise the node reports `TreeUnavailable`
until the root block becomes final.
This is a constraint on scheduling recovery. The height check for a hardcoded root also runs on
networks without a recovery date, where the node can still check the root against stored blocks.

If a competing fork becomes final during a read, the tree lookup discards the losing fork and checks
that the returned block matches the requested hash. The spend check verifies after reading the nullifiers
that the captured chain still agrees with the finalized tip. If they disagree, the service retries once
with the latest best chain. A second conflict returns `ChainChanged`. Callers can use
`RecoverySpendError::is_rejection` to tell a rejected spend from an inconclusive check
(`ChainChanged`, `TreeUnavailable` or `VerifierUnavailable`).

The [Sapling withdrawal test](../../crates/zakurad/tests/common/zip248/recovery_activation.rs) mines two
notes, withdraws one against the replayed root, and spends the resulting transparent output.
The [Regtest integration test](../../crates/zakurad/tests/pq_shielded_proof.rs) checks real Ironwood proofs
and the node’s decision about their roots and nullifiers. Run it with optimizations so proof generation
finishes within the timeout.

```sh
cargo test --locked --release -p zakura --features pq-shielded-proof-test --test pq_shielded_proof
```

One of these tests runs [random histories](../../crates/zakurad/tests/pq_shielded_proof/histories.rs):
a wallet moves its Sapling, Orchard and Ironwood notes, pays and shields coins, and spends notes twice,
while blocks are removed and brought back and the node restarts. A second node then takes the same
blocks by their checkpoints. The test decides on its own what the node must answer. A failure prints
the seed of its history, and `PQ_HISTORY_SEED` and `PQ_HISTORY_STEPS` run that one or a longer one.

The node derives the signing digest from the full transaction, including the encrypted outputs. For a
Sapling withdrawal, the caller must also supply the network's frozen root independently. A proof for a
different root fails even if it is valid for the tree chosen by the sender.

Sapling withdrawals check only the frozen Sapling root and create a single post-quantum transparent
coin. A key switch checks the Ironwood root and, when it spends Orchard notes, the final Orchard
root. Bonsai payments check only the Ironwood root. They can also spend and create legacy and
post-quantum transparent coins, which follow the same rules as in any other transaction. The proof
signs the spent coins, so the node looks them up before it checks the proof. A key switch has no
transparent coins. The node checks each nullifier against earlier spends and records it in its own
pool. This also catches duplicates within a block and lets rollback release those notes. The signed
balances determine the pool changes and the fee. New Ironwood notes enter both trees in output
order.

A wallet needs the path from its note to a valid anchor. The `z_getrecoverytreestate` RPC returns what the
node has for each pool at the end of a block: the root and the number of notes, and for Orchard and Ironwood
also the frontier. A tree without notes has no root, so the RPC leaves it out. The root is in the byte order
of the hash. The frontier is encoded as the number of notes in 8 little-endian bytes. If there are any, the
32-byte hash of the last leaf follows, and then the hashes of the completed subtrees to its left, from the
smallest to the largest.

- **Ironwood:** a wallet that starts from the frontier before its own note, and appends every later leaf, has
  the path to every later root. A node that started from a hardcoded frontier has none for older blocks.
- **Orchard:** the RPC returns the final tree for the block before activation and every later one, also when
  that block is not final yet. A reorg can then still change the tree.
- **Sapling:** the RPC returns the pinned or replayed final root from the last block of the tree
  onwards. A pinned root requires a finalized block. An unpinned root can change with a reorg.

A wallet with a Sapling or Orchard note must append every leaf from the start of the pool. It can compare the
root that it gets with the final one.

### 5.2 Hardcoded values

No block header commits to a recovery root, so the chain cannot authenticate one. A pruned node does not
have the old blocks either. So a release carries these values for each network:

| Pool | Values | At which block |
| --- | --- | --- |
| Sapling | height, block hash, number of notes, root | the last block before the freeze |
| Orchard | the same, and the frontier | a block below the activation height of recovery |
| Ironwood | the same, and the frontier | a block of the pool below the activation height of recovery |

**Hardcoded** means typed Rust constants next to the other
[network parameters](../../crates/zakura-chain/src/parameters/recovery_trees.rs), which are compiled into
the node. A node never reads these values from its config, the environment, a file or a peer. Only code can
give Regtest other values, for tests. A frontier is the hash of the last leaf and the hashes of the
completed subtrees, which are at most 33 hashes.

The values also carry the name of the tree construction (section 2), because a Sapling root does not show that
it is from another one.

A tree without notes has no root and no hashes, so its values say that there are none. No recovery proof is then
valid for that Sapling tree.

The two kinds of values differ in what they mean:

- **A pinned Sapling root is a protocol constant.** A Sapling recovery proof is valid only for this root,
  so every implementation must have the same one, and it belongs in the ZIP. It is certain only when the
  freeze is final (section 4.1).
- **The Orchard and Ironwood frontiers are starting points.** They are not part of the protocol. An
  implementation may choose another block, or none and compute the trees from the start. A full recompute
  must reproduce them.

The block of a frontier must be final when the release is made, and must not be later than the block
preceding the activation of recovery.

No value for Mainnet or Testnet is computed yet.

Before the node uses a frontier, it checks that the pool is active at that height, that recovery is not, that
the frontier has the hardcoded root and number of notes, and that the block hash is the one in its own
finalized chain. Where it stores the pool's note commitment tree at that block, it also compares the number of
notes. A node that synced from checkpoints does not store it for most blocks. The node checks the Sapling root
in the same way whenever it needs it, and only once the block of that root is final. It logs a wrong one the
first time.

`zakurad build-recovery-trees` computes the values from the blocks of an archive node, and prints the
constants. The command is only in builds with the `debug-commands` feature. It stops the Sapling tree before
the freeze height in the consensus configuration, and the Orchard tree before the activation height of
recovery. The JSON report includes the computed Sapling root, but the generated constants omit it until
the freeze is final. The JSON field `height` is the last block processed. Each tree reports its own
`last_height`, or `null` if the build included no blocks for that pool. The command explains missing
values and can save progress in a file of its own, which no node reads. It can also write a file for wallets (section 5.6).

The network can replace a freeze height that it did not enforce, and the chain then goes on with Sapling spends
or outputs. Once the database reaches the finality height, the command checks the full interval from
the freeze height through finality. It prints a Sapling constant only if no block in that interval used Sapling.
The reported `elapsed_seconds` includes this check.

A test of the source code checks the values of a release: they have the name of the construction in the source, a
Sapling root is for the block before a freeze height that is built into the release, and the frontiers are for
blocks in the table above.

### 5.3 Where a tree starts, and when it starts over

A tree starts from the hardcoded frontier. The block writer takes it together with the first block after
it. Startup can also restore the frontier alone if it ends at the finalized tip (section 5.4). A network
without a frontier for the pool starts an empty tree at the activation of the pool. It has an Orchard tree
only if it also has an activation height for recovery, because without that there is no final root to build.

One rule says whether the node can use a stored tree:

1. it carries the name of the tree construction in the source (section 2),
2. its last block is in the node's chain, and belongs in the tree,
3. the tree started where this release says: from exactly the same frontier, or empty if there is none, and
4. the node did not find out that this frontier is wrong when it computed the tree again (section 5.5).

With each block, the node does one of three things:

- **Wait**, if the block is not after the frontier yet.
- **Continue** the stored tree, if the rule allows it.
- **Start over** from the start that this release says, and add the stored blocks from there on. This deletes
  every row of the old tree at once, without reading them, in the same write that adds the first block after
  the start. If the node can't add that block, the old rows stay but are not used. A later release with the old
  frontier goes on with them.

So the node never compares its own tree with a hardcoded one. **A release that adds or moves a frontier makes
every node start over**, even if the old tree was right:

- An archive node loses nothing but time.
- **A pruned node loses the tree** if it no longer has every body after the new frontier. By default it keeps
  10,000 blocks, which is about 2.9 days at the 25 second block spacing of NU7. A frontier in a
  release is often older than that. The tree then stays unavailable until the node starts again from a
  published snapshot of a database that has the trees.

So a release should not move a frontier that an earlier release had, unless it was wrong. **Whoever publishes
a snapshot must take it from a node that has the trees.**

### 5.4 Activation

Networks that schedule both NU9 and recovery require `state.recovery_trees`. A writable node catches
up before accepting blocks. Otherwise a payment that needs a missing root could prevent the next
block from finalizing and leave the tree permanently behind.

Startup replays at most 100 stored blocks per batch and saves each completed batch. Ironwood runs
through the finalized tip. Orchard stops at the earlier of that tip and the last block before recovery.
The node can resume after an interruption. If a required block is missing, startup reports the pool
and block so the operator can restore the archive. Read-only nodes leave repairs to the writer.

### 5.5 Checking the hardcoded values

The checks in section 5.2 can't find a wrong root with the right number of notes. For Orchard and Ironwood, a
mistyped hash would no longer fit the hardcoded root. For Sapling there is nothing to compare the root with,
so **a mistyped Sapling root is only caught by computing the tree again**. That is required before a release
that has new values.

An archive node does this with `state.recompute_recovery_trees`, which is off by default. A pruned node
refuses to start with it. For each pool that has a hardcoded value, a background thread adds every block from
the activation of the pool to the block of that value. Then it compares the root and the number of notes. For
Orchard and Ironwood, it also checks that the hashes of the frontier have that root. It keeps its own progress in
the database, continues after a restart, and never touches the trees that the node uses. The recompute ends at the
block of the hardcoded value, so the freeze heights in the configuration don't affect it. Where a network has no
hardcoded value, there is nothing to compare.

The recompute only starts when the node has the block of the hardcoded value. So a node that is still syncing
computes nothing until then. After a rollback below that block, a finished tree stays, and counts again
when the block is back.

If the results differ, the node logs an error with both values. From then on it uses neither the hardcoded
value nor a tree that started from it, also after a restart and with the option off. The trees of
non-finalized chains that continue it are not used either. The computed tree stays in the database, and the
node compares it with the values of the release that is running. So a release with the right values works
without any other step.

If the computed tree can't be read, the node can't tell whether the value is right. Then it does not use the
trees that started from it, but it does not delete them either, and a rollback fails.

A computed tree that can be read but not decoded counts as missing. So **the node uses a wrong value again** if
it is hardcoded, until a recompute finds the difference again. The node logs a warning when it starts with such a
tree.

### 5.6 Section roots for wallets

The hash of the recovery trees differs from the one of the original trees, so a wallet needs a new path for
each of its notes. It does not need the whole tree for that. A **section** is a run of 65,536 notes: section
`k` holds the positions from `65,536 * k` to `65,536 * k + 65,535`. Its root is the node above all of those
leaves: the output of the hash with layer 15 at position `65,536 * k`. The wallet can compute the lower
16 siblings of a path from the leaves of the section that holds its note, and the upper ones from the roots of
all sections and the notes after them. A wallet that downloads only the sections of its own notes shows the
server which sections those are, and so about when it received the notes.

`zakurad build-recovery-trees --section-roots <file>` writes those roots. **A node never reads this file.** It
is for wallets only, and nothing in consensus depends on it. All integers are little-endian, and nothing
follows the last pool:

| Bytes | Field |
| --- | --- |
| 4 | `ZRSR`, in ASCII |
| 1 | version of the format: 1 |
| 1 | length of the network name, from 1 to 64 |
| that length | name of the network in UTF-8, as the node prints it: `Mainnet`, `Testnet`, `Regtest` or a configured name |
| 1 | section level: 16. This counts the levels above the leaves, so it is one more than the layer of a section root. A section has room for 2 to the power of this many notes |
| 1 | number of pools |

Then for each pool, in the order Sapling, Orchard, Ironwood. A pool without notes is left out, so the file can
have no pool at all:

| Bytes | Field |
| --- | --- |
| 1 | `S` for Sapling, `O` for Orchard or `I` for Ironwood, in ASCII |
| 4 | height of the last block that the tree holds |
| 32 | hash of that block, in the byte order of the block header, which is the reverse of what explorers show |
| 8 | number of notes in the tree |
| 32 | root of the tree |
| 4 | number of sections: the number of notes divided by the size of a section, rounded up |
| 36 for each section | root of the section (32), then its end height (4) |

The last section can have room for more notes. Its root follows the rule for nodes without a right child, like
every other node. The **end height** of a full section is the height of the block with its last note. The one of
a section with room is the height of the last block that the tree holds, even if that block has no note. The
next section can start in the block where the previous one ends, and one block can end several sections. So end
heights never decrease, but they can repeat.

The file is not signed, and no block commits to it. **A wallet must check it** before it uses a root:

- The format, version, network and section level are the expected ones, and the numbers of notes and sections
  fit each other and the tree.
- The last block, the number of notes and the root of the tree are the ones of a tree that the wallet already
  trusts, such as a value in section 5.2 for the same block.
- The section roots hash to that root.

The file does not say which tree construction it has (section 2). These checks refuse a file with another one,
because its root is not the trusted one.

The tree does not commit to the end heights. A wrong one makes the wallet read the wrong blocks. So the wallet
must also compare the root of each section that it rebuilds from blocks with the one in the file.

With `--snapshot`, the command saves the section roots that it has so far together with the trees. It refuses to
write section roots for a snapshot that was made without them, because the older ones can't be computed from the
trees. It can't notice every wrong end height in a snapshot that someone changed, so the snapshot must come
from a trusted place.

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

An Ironwood tree with 65,537 of those leaves has two sections. The second one only has the leaf at position
65,536.

| Value | Digest |
| --- | --- |
| root of section 0 | `053f379a457d5b1a1652cff4e1b5d118c217e21ce9da1c7ffb511abeeeb7478a` |
| root of section 1 | `3a506d1a4f71bbda822d4c54f63d27fc4a9a9f1ebcf3558115c5db5f5d12f44b` |
| root of the tree | `2d8498e4a343daf2f0f932436584f516b2de0df5580b2ba0a1531a586b3146d8` |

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
- Activation on public networks and changes to pool freezes that let recovery proofs through (section 4.1).
- Closing Sapling or Orchard to new notes earlier, while old notes stay spendable, as the draft ZIP on
  closure proposes.
- Serving Merkle paths to wallets.

## 8. Open questions

1. When will the book and Common agree on one tree hash? The choice of BLAKE2s still needs a protocol review.
2. At which height does recovery activate, and with which network upgrade?
3. At which height is Sapling frozen, and which network upgrade amends the freeze for recovery proofs?

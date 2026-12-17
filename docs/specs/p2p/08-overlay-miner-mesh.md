# 08 — Miner Mesh specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/08](../../design/p2p/08-overlay-miner-mesh.md).

## 1. Scope

Miner Mesh keeps the nodes that produce blocks directly connected to each other.
A mining node that sets `mining.miner_mesh` names a gateway in one extra output of each coinbase it builds.
A node that prefers gateways counts the gateways that recent best-chain blocks name, ranks them, and keeps connection places above its ordinary connection limit for the highest-ranked gateways it can reach.

This document specifies:

- the gateway output: its bytes, where it appears, and how a reader interprets it (§3);
- the recent-miner set and the ranking that a node derives from its best chain (§4);
- how the ranking becomes preferred places, preferred dials and admission decisions (§5);
- node roles, startup checks, the tracker's schedule, earlier `NodeId`s and the operator interface (§6);
- refusals and startup errors (§7), constants (§8) and invariants (§9).

Miner Mesh rules fall into three kinds:

- **Chain-visible.** The gateway output (§3) is part of a block. No consensus rule reads it: it never makes a block valid or invalid. An implementation that reads it follows §3.2 to agree with Zakura on which gateway a block names.
- **Peer-visible.** Miner Mesh adds no stream kind, capability bit, service ID or message. A peer sees only its effects: which nodes a node dials first, and which connections it admits or refuses with close code `1`.
- **Local policy.** Sections 4 to 6 are local policy. Another implementation may rank, hold and dial differently and still interoperate. Zakura's connection bounds depend on these rules.

This document relies on:

- [00](00-architecture-and-registry.md) for the stack-wide terms;
- [01](01-quic-transport-and-identity.md) for the `NodeId`, the key list, earlier `NodeId`s, the key file and QUIC-level connection slots;
- [02](02-handshake-sessions-and-regulation.md) for `max_connections`, the inbound share, admission before TLS, registration and duplicates, the peer memory budget that funds the preferred places, and close codes;
- [03](03-reactor-discovery.md) for the discovery book, node records, the candidate dialer and the rules it applies to preferred dials;
- [07](07-reactor-bpv1.md) for BPv1 and its own coinbase output;
- [09](09-node-integration-and-dual-stack.md) for node startup, the P2P stack setting and the other uses of earlier `NodeId`s.

At this revision BPv1 reads nothing from Miner Mesh, and a preferred place gives no BPv1 right.
Once a connection is admitted, every service treats a gateway like any other peer.

This document does not cover block validity (the Zcash protocol specification) or planned changes.
[10](10-appendix-reserved-and-unmerged.md) lists planned changes, including a proposal for BPv1 to read the gateway output.

## 2. Terms

Stack-wide terms are in [00](00-architecture-and-registry.md), among them preferred place, funded places, gateway, preferred set and known node. This document writes the funded places as `F`, and a preferred-set member as a member.

| Term | Definition |
|---|---|
| **gateway ID** | The first 20 bytes of a `NodeId`. A gateway ID **names** a node when the node's `NodeId` starts with it. |
| **gateway output** | A coinbase output that carries a gateway ID (§3.1). |
| **announce** | Write a gateway output into every coinbase the node builds. |
| **prefers gateways** | A node prefers gateways when it has a miner address or sets `mining.miner_mesh` (§6.1). Only such a node has a non-empty ranking. |
| **own gateway** | A node that sets `mining.miner_mesh` and leaves `mining.miner_mesh_gateways` empty. Blocks name it by its own gateway ID. |
| **mining pool** | A group of miners that one operator runs. A mining pool names one gateway (§3.5). |
| **relay** | An own gateway without a miner address. It announces nothing and keeps places for its mining pool's template nodes. |
| **template node** | A node that an own gateway's `mining.miner_mesh_template_nodes` lists by gateway ID. The own gateway, usually a relay, keeps a place for it whatever the blocks say. |
| **window** | The heights whose blocks count at the current tip (§4.1). |
| **recent-miner set** | The node's record, for each height in the window that it has read, of the block hash and the gateway ID the block names, if any. |
| **counted block** | A block recorded in the recent-miner set. |
| **block count** | The number of counted blocks that name one gateway ID. |
| **synced** | The Miner Mesh freshness condition on the verified tip (§4.4). |
| **ranking** | The ordered list of template nodes and gateway IDs from which the node chooses its preferred set (§4.5). An entry of the ranking is a **ranked gateway**. |
| **settlement** | The step after TLS in which the node moves a dial's slot charge to the proved `NodeId` and resolves the ranked gateways again with that node as an owner. It refuses the dial when this raises ordinary slots and leaves them above the dial's ordinary limit, or raises ordinary inbound and leaves it above that limit's inbound share (§5.5 rule 4). A dial **settles** in this step. |
| **resolve** | Find the one known node that a ranked gateway's ID names (§5.1). |
| **standing** | What the node knows about reaching the node a ranked gateway resolves to: `unmatched`, `backoff`, `dialable`, `dialing` or `connected`. **Available** means `dialable`, `dialing` or `connected`. |
| **ambiguous** | A ranked gateway whose ID names two or more known nodes; that two or more owners answer for; or that resolved to a known node that starts with its ID while one owner, which did not prove that node, answers for it (§5.1 rule 6). It resolves to no node. |
| **owner** | A node that holds a connection slot whose TLS handshake proved it, and whose `NodeId` or one of whose earlier `NodeId`s starts with a ranked gateway's ID. The owner **answers for** that gateway. |
| **move** | A record that a dial to `NodeId` A reached a node that answered as `NodeId` B, with A among its earlier `NodeId`s (§6.4). |
| **hold** | `H`: the number of preferred places the node keeps now, at most `F` (§5.2). |
| **preferred slot**, **ordinary slot** | Each member that holds at least one connection slot counts one preferred slot. Every other slot is ordinary (§5.3). |
| **cap** | The ordinary connection limit `max_connections` ([02](02-handshake-sessions-and-regulation.md)). |

The glossary term **preferred place** ([00](00-architecture-and-registry.md)) means one unit of the hold: a connection slot above `cap` that only a member may take.

## 3. The gateway output

### 3.1 Layout

A gateway output is a transparent output of a coinbase transaction, of any transaction version.
Its value is `0`.
Its lock script is 25 B:

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `op_return` | `u8` | `0x6a` (`OP_RETURN`) |
| 1 | 1 | `push` | `u8` | `0x17`: push the next 23 bytes |
| 2 | 2 | `tag` | `[u8; 2]` | `0x4d 0x52` (ASCII `MR`, "Miner Record") |
| 4 | 1 | `version` | `u8` | `0x01` |
| 5 | 20 | `gateway_id` | `[u8; 20]` | The first 20 bytes of the gateway's `NodeId` |

The serialized output is 34 B: an 8-byte value of zero, the `CompactSize` script length `0x19`, and the script.

Test vectors:

| Input | Output |
|---|---|
| `NodeId` `000102…1f` (bytes `0x00` to `0x1f`) | Script `6a174d5201000102030405060708090a0b0c0d0e0f10111213` |
| The same `NodeId` | Serialized output `0000000000000000196a174d5201000102030405060708090a0b0c0d0e0f10111213` |
| `NodeId` `bee4ed7d2e07dd73d681bdc52e8efb8aa4860cfbe832ef5b1479d7b313a9b72f` (node secret 32 × `0x01`, [01](01-quic-transport-and-identity.md) test vectors) | Script `6a174d5201bee4ed7d2e07dd73d681bdc52e8efb8aa4860cfb` |
| Script of the first row with byte 4 set to `0x00`, `0x02` or `0xff` | Not a gateway output |
| Two gateway outputs in one coinbase, with equal or different gateway IDs | The block names no gateway |

### 3.2 Reading a coinbase

A reader that wants the gateway a block names MUST apply these rules:

1. The reader examines every transparent output of the block's coinbase transaction, which is the block's first transaction.
2. An output is a gateway output only when its value is 0 and its lock script is the 5 bytes `6a 17 4d 52 01` followed by 20 more bytes and nothing else. An output with another version byte, another push encoding, another script length or a nonzero value is not a gateway output.
3. When one output is a gateway output, the block names its `gateway_id`.
4. When no output is a gateway output, or when two or more are, the block names no gateway. Two gateway outputs with the same `gateway_id` also name no gateway.
5. The position of the gateway output among the transparent outputs does not matter.

Reason (rule 4): a miner whose coinbase names two gateways has made no choice, so neither gets the block.

The reader uses the gateway ID as written.
It does not check that any node has that gateway ID.

### 3.3 Writing

1. A node that announces (§6.1) MUST add one gateway output to every coinbase it builds, and no second one.
2. Zakura adds it after every other transparent output: after the miner reward when that is transparent, after the funding stream outputs, and after the BPv1 commitment output when BPv1 adds one ([07](07-reactor-bpv1.md)).
3. Zakura counts the 34 B of the output when it sizes the coinbase for a block template, so the template's transactions still fit the block size limit.
4. A node that does not announce adds no gateway output.

### 3.4 No effect on validity

No consensus rule reads the gateway output.
A node MUST NOT reject a block, and MUST NOT penalize the peer that sent it, because of a gateway output, a malformed one, or several.
A node that does not prefer gateways never reads gateway outputs.

A BPv1 commitment output starts with `6a 23 42 50 01` ([07](07-reactor-bpv1.md)).
It never satisfies rule 2 of §3.2, and a gateway output is never a BPv1 commitment output.

### 3.5 Choosing and running a gateway

A mining pool names one gateway: its mining node by default, or a relay that `mining.miner_mesh_gateways` names (§6.1).

Other nodes keep a place for a gateway only when they can resolve it and reach it (§5.1, §5.2).
A gateway therefore:

1. runs the v2 stack, because other nodes find it by its `NodeId`;
2. keeps the same `NodeId` across restarts, because blocks name it for two days ([01](01-quic-transport-and-identity.md), key file; §6.2 rule 6);
3. listens on an address that other nodes can reach and that its node record lists ([03](03-reactor-discovery.md)), so other nodes' books can hold a usable record for it.

A gateway that no book holds can still take a place by calling in, when the node admits the call before TLS (§5.4): once its TLS handshake proves its `NodeId`, it becomes the owner of its ranked gateway.

A gateway that adds a key to its key list gets a new `NodeId`, and its handshake still proves the earlier `NodeId` ([01](01-quic-transport-and-identity.md), earlier `NodeId`s).
Blocks that name the earlier gateway ID keep the gateway's place under its new `NodeId` (§5.1).

## 4. The recent-miner set and the ranking

This section is local policy.
Only a node that prefers gateways runs it.

### 4.1 The window

Let `tip` be the height of the verified tip.

1. When `tip < 10`, the window is empty.
2. Otherwise the newest height in the window is `newest = tip - 10`.
3. The oldest height in the window is the lowest height `oldest >= 0` for which the sum of `spacing(k)` over `k = oldest + 1` to `newest` is below 172,800 s (two days).

`spacing(k)` is the network's target block spacing at height `k`: 150 s before Blossom, 75 s from Blossom, and 25 s from NU7.
The window therefore holds 1,152 blocks at 150 s, 2,304 blocks at 75 s and 6,912 blocks at 25 s, and a mix near a spacing change.

Reason: a block 10 deep rarely leaves the best chain, so the counts rarely need repair; at 25 s a block starts counting about four minutes after it is mined.

### 4.2 Counting

1. For each height in the window, the node reads the best-chain block at that height and records its hash and the gateway ID it names under §3.2, or none.
2. A height counts once, however often the node reads it.
3. When the tip moves, the node recomputes the window and drops every recorded height outside it. When the tip moves to a lower height, this drops the heights that are now less than 10 below the tip.
4. The block count of a gateway ID is the number of recorded heights whose block names it.

§6.3 gives the order in which the node reads heights.
Until the node has read every height in the window, block counts are a lower bound.

### 4.3 Reorg repair

The chain state reports a **reset** when the tip moves to another chain, and also when it skips tip changes.
On a reset to a new tip, after it applies rule 3 of §4.2:

1. Let `prev` be the tip the node followed before the reset. Let `lowest = max(1, min(prev height, new tip height) - 1,000)`. 1,000 blocks is `MAX_BLOCK_REORG_HEIGHT`, the deepest reorg the node's chain state accepts.
2. When the best-chain block at `prev`'s height still has `prev`'s hash, no recorded block was displaced, and the repair ends.
3. Otherwise the node compares the hash of every recorded height at or above `lowest` with the best chain. When any differ, it forgets the lowest differing height and every recorded height above it.
4. When any read in rule 2 or rule 3 fails, the node forgets every recorded height at or above `lowest`, and waits 5 s before it continues.

The node reads forgotten heights again under §6.3.
A recorded block that still matches says nothing about the blocks below it, so rule 3 compares every height a reorg could reach.

Known limit: the comparisons see the best chain at the time of the repair.
If the best chain switches to another chain, more than 10 blocks deep, and back before the node handles the next tip change, a block read from the other chain can stay recorded.
It stays until it leaves the window or a later repair finds it.

### 4.4 Synced

For Miner Mesh, a node is synced when:

- on Mainnet, it has a verified tip, and the tip block's time is at most 6 hours before the node's clock;
- on Testnet and Regtest, always.

The block template RPCs use the same condition.

### 4.5 The ranking

The node publishes a ranking with two parts:

1. **Template nodes**, in configuration order, each with its block count, which may be 0. The node publishes them from startup, synced or not.
2. **Block-ranked gateways**, only while the node is synced: every gateway ID with a block count of at least 10, the largest block count first, then the lowest gateway ID bytes first. While the node is not synced, this part is empty.

Reason (part 2): a node that mines rarely does not take places meant for regular miners, and a syncing node does not spend places on gateways that may be stale.

The network layer then normalizes the ranking:

1. It drops the gateway ID that the local node's own `NodeId` starts with, from both parts.
2. It keeps each gateway ID once. A template node keeps its first entry, and a template node's gateway ID never appears again among the block-ranked gateways.
3. It keeps at most 10 template nodes.
4. It keeps at most 256 entries. When more remain, it orders them by rank (§4.6 rules 1 and 2), then by gateway ID, and keeps the first 256. Template nodes then follow gateway-ID order. An entry cut at the rank of the 256th entry joins again when an owner answers for it and the entry resolves to no node, to that owner, or to a `NodeId` the owner proved. Entries of a lower rank do not join. With the joined entries, the node cuts at 256 again. Within one rank it orders `connected` entries first, then, among `connected` entries, previous members first, then the lower gateway ID. Only a window that holds blocks at 25 s spacing can produce more than 256 entries: 257 entries need at least 2,470 counted blocks, and a window at 75 s holds 2,304.

The tracker publishes after each tip change, after it has read every height it can read, and at least every 60 s (§6.3).
The network layer reads the latest ranking at the start of every candidate-dialer dial cycle ([03](03-reactor-discovery.md), dialing), and applies it to the connection slots in the same dial cycle.
Publishing an unchanged ranking changes nothing.

### 4.6 Rank order

Where §5 walks the ranking "in rank order", it uses this order:

1. Template nodes before block-ranked gateways. All template nodes share one rank, whatever their block counts.
2. Among block-ranked gateways, the larger block count first.
3. Within one rank, a ranked gateway resolved to a `connected` node before one that is not.
4. Within one rank, among `connected` ranked gateways, when the node applies a new ranking or a node releases its last slot (§5.7), one whose node was a member before the change goes first. The node does not apply this rule after an inbound proof, after a dial's TLS proof, or when a node keeps only outbound slots that TLS has not proved.
5. Otherwise the order the entries had before the change. A ranking that the node applies in a dial cycle (§5.7) starts from the order of §4.5: template nodes in configuration order, block-ranked gateways by gateway ID.

Reason (rules 3 and 4): at a tie, the connected gateway keeps its place, so the preferred set does not churn from one dial cycle to the next.

## 5. Preferred places

This section is local policy.
It applies only on a node that runs the v2 stack.
A node that does not prefer gateways has an empty ranking, holds no preferred place (`H = 0`), and admits at most `cap` connections.

### 5.1 Resolving ranked gateways

In every candidate-dialer dial cycle, the node resolves each ranked gateway `G`:

1. It collects the known nodes whose `NodeId` starts with `G`: its registered peers, the earlier `NodeId`s that its moves map to a registered peer (§6.4), the nodes it dials now, and the nodes in its discovery book. The book counts every entry and static candidate, expired or not.
2. Two or more distinct `NodeId`s → `G` is ambiguous.
3. None → `G` is `unmatched`.
4. One node `N` → `G` resolves to `N` with this standing:
   - `connected` when `N` is registered, or a move maps `N` to a registered peer;
   - `dialing` when the node dials `N`, or the `NodeId` a move maps `N` to;
   - `unmatched` when the book holds no usable record or static candidate for `N` ([03](03-reactor-discovery.md));
   - `backoff` when the book holds `N`'s entry in backoff, or the dialer holds every IP of the entry in `(NodeId, IP)` backoff ([03](03-reactor-discovery.md));
   - `dialable` otherwise.

When it applies the dial cycle's ranking to the connection slots, and when it admits a connection (§5.4, §5.5), the node resolves each ranked gateway again against its owners:

5. Two or more owners answer for `G` → `G` is ambiguous.
6. One owner `O` answers for `G`:
   - when `G` is already ambiguous, it stays ambiguous;
   - when `G` resolved to no node, or to `O`, `G` resolves to `O` as `connected`;
   - when `G` resolved to another node `N`, and `O` proved `N` as an earlier `NodeId` or `N` does not start with `G` (a move or an earlier proof put `N` there), `G` resolves to `O` as `connected`; but while `N` still holds a connection slot, `G` stays as it was, and `N`'s dial settles it;
   - when `G` resolved to another node `N` that starts with `G` and that `O` did not prove, `G` is ambiguous.
7. When it applies a ranking, a ranked gateway resolved as `connected` to a node that holds no slot proved by TLS becomes `dialing` when that node holds an outbound slot, and `backoff` otherwise. The node applies this rule before rules 5 and 6.

An ambiguous gateway resolves to no node.
It stays ambiguous until the node applies its next ranking, which resolves it again from scratch.

Reason (rule 2): a gateway ID is 20 bytes, so two nodes can share one; finding a key whose `NodeId` starts with a given gateway ID takes about 2^160 work, and finding two keys whose `NodeId`s share a gateway ID takes about 2^80 work. When the node cannot tell which node the miners named, it prefers neither.
Reason (rule 6): only the node that holds a gateway's keys can prove its earlier `NodeId`, so a node that proves it fills the gateway's place under its current `NodeId`.

[03](03-reactor-discovery.md) states the matching dial rule: the node does not dial a gateway ID that names more than one known node.

### 5.2 The hold and the preferred set

A ranked gateway **counts toward the hold** when it resolves to one node with a standing other than `unmatched`, or when it is a template node that is not ambiguous.

The hold is `H = min(F, D + T)`, where `D` is the number of distinct nodes that counting entries resolve to, and `T` is the number of counting template nodes that resolve to no node.

The node forms the preferred set by walking the ranking in rank order with a place count that starts at 0:

1. When the entry resolves to a node that already took a place, add that node to the set if the entry is available and the node is not in the set yet. Take no new place.
2. Otherwise, when the place count equals `H`, skip the entry.
3. Otherwise, when the entry is not available and is not a template node that is not ambiguous, skip the entry.
4. Otherwise take a place. When the entry resolves to a node, that node has a place, and the node joins the set if the entry is available.

Consequences:

- A block-ranked gateway in `backoff` counts toward `H` but takes no place in the walk, so the next available gateway fills its place.
- A template node takes its place in the walk even while it is unavailable, so no lower entry fills it. When `F` is no more than the number of template nodes, block-ranked gateways get no place.
- One node fills at most one place, however many ranked gateways it answers for.
- An ambiguous gateway never counts toward `H` and never joins the set, even when it is a template node.

### 5.3 How connections count

The node counts connection slots by the `NodeId` they are charged to: for a dial, the `NodeId` it dials, under the move rule of §5.5; after TLS, the `NodeId` that TLS proved.

1. Each member that holds at least one slot counts one preferred slot. Every other slot is ordinary.
2. A member that holds an inbound slot counts its preferred slot as inbound. **Ordinary inbound** is the number of inbound slots minus the number of members that hold an inbound slot.
3. The node derives the split from the current preferred set at each check. A change of the preferred set changes only how existing slots count. It never closes a connection.

The **claim rule** checks and charges one slot for peer `P` in one step:

1. When the total number of slots is at least `cap + H` → refuse.
2. When `P` is a member and holds no slot → grant a preferred slot.
3. When ordinary slots number at least `cap` → refuse.
4. When the claim is inbound and ordinary inbound is at least the inbound share of `cap` ([02](02-handshake-sessions-and-regulation.md)) → refuse.
5. Otherwise grant an ordinary slot.

When the hold shrinks, the total may exceed `cap + H`, and ordinary slots may exceed `cap`.
The node closes nothing; it refuses new ordinary claims until slots free.

### 5.4 Inbound admission

Before TLS, [02](02-handshake-sessions-and-regulation.md) refuses an attempt when no inbound connection slot is free.
A place is free when the total number of slots is below `cap + H` and either:

- ordinary slots are below `cap` and ordinary inbound is below the inbound share, or
- fewer than `H` members hold a slot.

Reason: TLS proves the caller's `NodeId` only in its last flight, so a preferred place that no member fills admits callers whose `NodeId` the node does not know yet.
The per-address limits and the handshake cadence of [02](02-handshake-sessions-and-regulation.md) still apply, and a caller that turns out to be ordinary is refused after TLS and keeps its cadence charge.

After TLS, the node knows the caller's `NodeId` and earlier `NodeId`s:

1. It resolves the ranked gateways again with the caller as an owner (§5.1 rules 5 and 6).
2. When no ranked gateway changes, it applies the claim rule under the current hold and preferred set.
3. Otherwise it re-forms the hold and the preferred set from the changed ranking (§5.2), without rule 4 of §4.6. It applies Keeping inbound members (§5.7), with the current members as the previous members.
4. It applies the claim rule under the re-formed hold and set. Then it refuses when either holds, where "before the claim" means under the current set before the claim:
   - ordinary inbound is higher than before the claim and above the inbound share;
   - the caller raised the number of ambiguous ranked gateways, and ordinary slots are more than before the claim and above `cap`.
5. On a grant under rule 4, the changed ranking, its hold and its set become current.

A member that the caller outranks stays connected, and its slot becomes ordinary.
Ordinary slots may then exceed `cap`, by at most `H`, until slots free.

### 5.5 Outbound dials

1. A dial to `NodeId` `A` charges its slot to `current(A)`: the `NodeId` that a move maps `A` to, or `A` when there is no move. A candidate-dialer dial that would not take a preferred slot first needs ordinary slots below discovery's ordinary cap: `max_connections` minus the connection headroom ([03](03-reactor-discovery.md)), which at defaults is 83 on Mainnet and 88 on Testnet and Regtest. Otherwise the node refuses it as **ordinary-full**. The claim rule then applies. A refusal under its rule 3 is also ordinary-full. Bootstrap and maintained dials skip the discovery check.
2. When the claim is refused as ordinary-full, `A` differs from `current(A)`, and `A` is a member, the node charges the dial to `A` instead, at most once per 30 s per move. This is the **rollback probe**. Reason: a gateway that went back to the key list of its earlier `NodeId` can reclaim its place, even while the ordinary slots that its last known `NodeId` would need stay full.
3. When TLS proves a `NodeId` `B` that differs from `A`, the node records the move (§6.4) at once. When `B` already has a registered connection, the node then closes the new connection with close code `0` before the control handshake ([02](02-handshake-sessions-and-regulation.md), registration and duplicates) and settles no slot. A refusal under rule 4 keeps the move.
4. After TLS proves the peer's `NodeId` `B`, the node moves the slot's charge to `B`. It resolves the ranked gateways again with `B` as an owner (§5.1 rules 5 and 6). For rule 6, the slot under settlement does not count as a slot of the `NodeId` it was charged to. When a ranked gateway changes, it re-forms the hold and the preferred set (§5.2), without rule 4 of §4.6, and applies Keeping inbound members (§5.7), with the current members as the previous members. When no ranked gateway changes, it settles under the current hold and preferred set. It refuses when the change raises ordinary slots and leaves them above the dial's ordinary limit, or raises ordinary inbound and leaves it above the inbound share of that limit. The dial's ordinary limit is discovery's ordinary cap ([03](03-reactor-discovery.md)) for a candidate-dialer dial, preferred dials included, and `cap` for a bootstrap or maintained dial. On a grant, the re-formed ranking, hold and set become current. When the grant moves the charge from `A` to `B`, the node then applies Releases (§5.7) to `A`.

### 5.6 The preferred dial pass

Each candidate-dialer dial cycle ([03](03-reactor-discovery.md)) starts with the preferred pass:

1. The node resolves the ranking (§5.1), applies it to the connection slots (§5.2, §5.7), and reads back the preferred set.
2. It walks the members in rank order. It stops when no connection slot below `cap + F` is free, when the concurrent-dial limit of [03](03-reactor-discovery.md) is reached, or when the discovery address-attempt room of the QUIC endpoint ([01](01-quic-transport-and-identity.md)) is used up.
3. It skips a member that is not `dialable`, and a member that it dials now under either `NodeId` of a move.
4. It skips a member whose `NodeId` is lower than the local `NodeId` in lexicographic byte order (the first byte that differs decides), until the mutual-dial grace of [03](03-reactor-discovery.md) has passed.
   The grace starts in the first dial cycle that finds the member in the set and `dialable`. It starts again after a dial cycle that does not, and after a dial to the member starts.
5. It chooses addresses as the ordinary pass does, with the `(NodeId, IP)` backoff ([03](03-reactor-discovery.md)) and the per-host admission limit ([02](02-handshake-sessions-and-regulation.md), section "Connection slots, the outbound reserve and the dial reserve"). It skips the member when no address remains, or when its addresses need more attempts than the room left.
6. It starts the dial.

The ordinary pass then uses what remains.
Preferred dials share the concurrent-dial limit, the per-host admission limit and the `(NodeId, IP)` backoff with ordinary dials, and do not count against discovery's ordinary caps ([03](03-reactor-discovery.md)). Unlike the ordinary pass, the preferred pass may dial a configured seed that is also a ranked gateway ([03](03-reactor-discovery.md), section "Bootstrap dialer").

Reason (rule 4): a dial holds its slot from its start, so when two gateways that prefer each other dial each other at once, each one's own dial fills the place it keeps for the other, and both calls fail. The node cannot know whether the other node prefers it back, so it always lets the node with the lower `NodeId` dial first.

### 5.7 Changes and releases

**Applying a ranking.** In every dial cycle, the node replaces its ranking with the one it just resolved, re-forms the preferred set, and then applies the two rules below.

**Keeping inbound members.** When the new set would leave more ordinary inbound slots than the inbound share, the node keeps in the set the previous members that hold an inbound slot and are still available, highest rank first.
The node applies this rule every time it re-forms the preferred set: when it applies a ranking, after Deferring rollbacks changes the set, after an inbound proof (§5.4), after a dial's TLS proof (§5.5), and after a release (Releases below).
The previous members are the members just before that re-formation.
The inbound share is that of `cap`, except at the settlement of a candidate-dialer dial, which uses the inbound share of discovery's ordinary cap (§5.5 rule 4).
Each kept member replaces the lowest-ranked new member that holds no inbound slot.
The node stops when ordinary inbound fits the share or no such member remains.
It keeps the set it would have formed, and installs that set at the next slot release that changes no ranked gateway, applying this rule again.

**Deferring rollbacks.** While discovery's ordinary slots are full ([03](03-reactor-discovery.md)), a `dialable` ranked gateway whose node has a move still before its recheck time (§6.4) counts as `backoff` for the dial cycle, when the move's current `NodeId` is not a member or already holds a slot.
The node repeats this rule until the preferred set stops changing.
Reason: its dial would be charged as ordinary and refused, so the next available gateway takes the place instead.

**Releases.** When a node releases its last slot, every ranked gateway that resolves to it with an available standing becomes `backoff`, the remaining owners resolve the gateways again (§5.1 rules 5 and 6), and the node re-forms the set.
When a node keeps only outbound slots that TLS has not proved, ranked gateways that resolve to it become `dialing`.
The next dial cycle resolves every ranked gateway from scratch.

A member that leaves the preferred set stays connected.

### 5.8 What a preferred place grants

A preferred place grants a slot under §5.3 to §5.5 and a dial under §5.6, and nothing else.
A member gets no extra receive share, output share, local send priority, cadence or service right.
The bootstrap dialer does not release a seed connection to a member ([03](03-reactor-discovery.md)).

## 6. Local policy

### 6.1 Node roles

Configuration keys in `[mining]` decide a node's role:

| `miner_address` | `miner_mesh` | `miner_mesh_gateways` | Role |
|---|---|---|---|
| unset | `false` | empty | No Miner Mesh: no ranking, no preferred place, no gateway output. |
| set | `false` | empty | Mining node: prefers gateways, announces nothing. |
| set | `true` | empty | Own gateway that mines: announces its own gateway ID, prefers gateways and keeps places for its template nodes. |
| set | `true` | one entry | Mining node behind a relay: announces the entry's gateway ID and prefers gateways. The relay keeps it a place only when the relay lists it as a template node. |
| unset | `true` | empty | Relay: announces nothing, prefers gateways, keeps places for its template nodes. |
| unset | `true` | one entry | Prefers gateways; announces nothing; warns at startup. |
| any | `false` | non-empty | Refused at startup. |

Each entry of `mining.miner_mesh_gateways` and `mining.miner_mesh_template_nodes` is 64 hexadecimal digits (a `NodeId`, of which the node keeps the first 20 bytes) or 40 hexadecimal digits (a gateway ID), in either case.
Any other entry is a configuration error.

A mining node behind a relay does not need the v2 stack to announce.
To use the relay's place, it runs the v2 stack and keeps its `NodeId`.

### 6.2 Startup checks

The node refuses to start when:

1. `mining.miner_mesh_gateways` has more than one entry;
2. `mining.miner_mesh_template_nodes` is not empty and any of these holds: `mining.miner_mesh` is `false`; `mining.miner_mesh_gateways` is not empty; the list has more than 4 entries; two entries name the same gateway ID; an entry names the node's own gateway ID;
3. `mining.miner_mesh` is `false` and `mining.miner_mesh_gateways` is not empty;
4. `mining.miner_mesh` is `true`, `mining.miner_address` is set, and the mining configuration cannot build coinbases, for example because the address belongs to another network;
5. the node is its own gateway and does not run the v2 stack: `network.p2p_stack` resolves to `legacy`. The value `default` resolves to `legacy` on Mainnet and to `dual` on every other network ([00](00-architecture-and-registry.md));
6. the node is its own gateway and cannot pin its node secret: a configured `zakura_node_secret_key` is invalid, or the key file cannot be read, parsed, or created and saved ([01](01-quic-transport-and-identity.md), key file);
7. `mining.miner_mesh_gateways` names the node's own gateway ID.

The node starts and logs a warning when:

1. `mining.miner_mesh_gateways` is set and `mining.miner_address` is not, so the node builds no coinbase that could name the gateway;
2. the node is its own gateway and `network.zakura.listen_addr` is unset or a loopback address, so other nodes cannot dial it;
3. template nodes are configured and `F` is no more than their number, so block-ranked gateways get no place, or, with `F = 0`, no template node gets one either.

### 6.3 Tracker schedule

The **tracker** is the task that keeps the recent-miner set and publishes the ranking.
It starts with the node when the node prefers gateways, and publishes the template nodes at once.

Each step of its loop is the first that applies:

1. A tip change is pending → follow it (§4.2 rule 3, then §4.3 for a reset).
2. The window has an unread height above the last unreadable height → read the newest such height.
3. Otherwise wait for a tip change, or for 60 s after the last publication.

Reading one height takes three state reads: the best-chain block hash at the height, the txids of the block with that hash, and the first of those transactions.
Each read times out after 10 s.
When a read fails or times out, the tracker waits 5 s and continues the loop.
When the state returns no block or no coinbase, the height is **unreadable**: the block may be pruned, or may have just left the best chain.
The tracker reads no height at or below the last unreadable height until the tip moves.

Reason: a pruned node then makes one failed read per tip change.

The tracker publishes:

- after it follows a tip change;
- after a read that leaves nothing to read;
- when 60 s have passed since the last publication, checked after every step.

It publishes block counts from an incomplete window, because a pruned node never completes its window and holding the ranking back would empty it during every repair.
It stops when the chain state stops publishing tip changes. When the tracker stops, the node stops, as it does when any other supervised node task ends ([09](09-node-integration-and-dual-stack.md), node-stopping events).

### 6.4 Moves

A move ties an earlier `NodeId` to the `NodeId` a node answers with now ([01](01-quic-transport-and-identity.md), earlier `NodeId`s).

1. When a dial to `A` reaches a node whose TLS handshake proves `NodeId` `B` other than `A`, the node records the move `A → B`, replacing any earlier move for `A`.
2. When a connection registers under `NodeId` `A`, in either direction, the node forgets any move for `A`.
3. Only the node's own dials record moves. An inbound connection's earlier `NodeId`s count for §5.1 rule 6 only while the connection holds a slot.
4. The node keeps at most 1,024 moves and forgets the oldest first. Moves do not survive a restart: one dial learns a move again.
5. Each move has a recheck time, 30 s after the node recorded it. The rollback probe (§5.5 rule 2) is allowed only after the recheck time, and moves it 30 s later.

A dial that reaches a node already registered under its new `NodeId` follows [02](02-handshake-sessions-and-regulation.md) (registration and duplicates).

### 6.5 State scope and bounds

All Miner Mesh state is node-scoped.
No Miner Mesh state survives a restart; the tracker rebuilds the recent-miner set from the chain state.

| State | Bound |
|---|---|
| Recent-miner set | One entry per height in the window: at most 6,912 at 25 s spacing |
| Ranking | At most 10 template nodes and 256 entries in all; the published ranking before normalization holds at most 4 template nodes and one entry per gateway ID that counted blocks name |
| Hold and preferred set | At most `F`, which is at most 10 |
| Earlier `NodeId`s per owner | At most 30 ([01](01-quic-transport-and-identity.md)), kept while the owner holds a slot proved by TLS |
| Moves | At most 1,024 |
| Members waiting for the mutual-dial grace | At most the preferred set |

The tracker reads only coinbases, never whole blocks.
The node holds no lock across a chain-state read.

### 6.6 Operator interface

The admin RPC method `getminermeshinfo` takes no parameters and returns a result even when no v2 endpoint or coverage tracker exists, evaluating endpoint and tracker availability independently. Every `NodeId` field is 64 lowercase hexadecimal characters and every gateway ID field is 40 lowercase hexadecimal characters:

| Field | Type | Meaning |
|---|---|---|
| `node_id` | 64-hex string or null | The local `NodeId`; null without the v2 stack |
| `announced_gateways` | array of 40-hex strings | The gateway ID the node announces; at most one entry |
| `mining` | bool | The node has a miner address that builds coinbases (its block template RPCs are available) |
| `synced` | bool | §4.4, evaluated at the call |
| `window` | object or null | Null when the node does not prefer gateways |
| `window.tip` | integer or null | The tip height the counts follow; null before the first tip |
| `window.newest`, `window.oldest` | integer or null | The window's bounds; null while the window is empty |
| `window.checked` | integer | Recorded heights |
| `window.coverage` | number | 0 with no tip; 1 with a tip and an empty window; otherwise `checked` divided by the window length |
| `gateways` | array | The last ranking the slot checks applied, in rank order, at most 256 entries; empty without the v2 stack |
| `gateways[].gateway_id` | 40-hex string | The gateway ID |
| `gateways[].blocks` | integer | Its block count |
| `gateways[].state` | string | `preferred` (available member), `standby` (available, not a member), `backoff`, `unmatched` (no node, or standing `unmatched`) or `ambiguous` |
| `gateways[].template_node` | bool | The entry is a template node |
| `gateways[].connected` | bool | The entry resolves to a registered peer |
| `hold` | integer | `H`; 0 without the v2 stack |
| `slots` | object or null | Null without the v2 stack |
| `slots.limit` | integer | `cap + F` |
| `slots.in_use`, `slots.preferred`, `slots.ordinary`, `slots.inbound` | integer | Slots in use, preferred slots, ordinary slots, inbound slots |
| `peers` | array | Registered native peers in `NodeId` order, at most `slots.limit`; empty without the v2 stack |
| `peers[].node_id`, `peers[].inbound`, `peers[].preferred` | 64-hex string, bool, bool | The peer's `NodeId`; whether it holds any inbound slot; whether it is a member |

Example result on an unsynced node without a v2 endpoint, tracker or miner address:

```json
{
  "node_id": null, "announced_gateways": [], "mining": false,
  "synced": false, "window": null, "gateways": [], "hold": 0,
  "slots": null, "peers": []
}
```

The method reads the peers and the slot state one after the other, so a connection that opens or closes in between can appear in one and not the other.
`synced` can differ from the published ranking until the tracker's next publication.

The tracker reports these gauges and counters: `mining.mesh.gateways`, `mining.mesh.window.checked`, `mining.mesh.window.total`, `mining.mesh.gateway.top_blocks`, `mining.mesh.announcing`, `mining.mesh.gateway.local_blocks` (the block count of the gateway the node announces, or of its own gateway ID on a relay), `mining.mesh.reorg.repairs` and `mining.mesh.reorg.repair_failures`.

## 7. Closes and errors

### 7.1 Fault closes

Miner Mesh defines no close row.
A conformant peer never causes a fault close through Miner Mesh, and a nonconformant one cannot either.

### 7.2 Refusals

| Condition | Outcome |
|---|---|
| Before TLS, no inbound place is free (§5.4) | The QUIC endpoint refuses the attempt ([02](02-handshake-sessions-and-regulation.md), admission before TLS) |
| After TLS, an inbound claim is refused (§5.4) | Close with close code `1` (resource) ([02](02-handshake-sessions-and-regulation.md)) |
| A dial's claim is refused (§5.5 rules 1 and 2) | The dial does not start. A candidate-dialer dial ends as a local limit: no failure count, no `(NodeId, IP)` backoff, and the next dial cycle waits 1 s ([03](03-reactor-discovery.md)). The book entry keeps the attempt time that discovery recorded when it started the dial. A bootstrap or maintained dial retries after 1 s and counts no failure. |
| After TLS, a dial's settlement is refused (§5.5 rule 4) | Close with close code `1` (resource). A candidate-dialer dial ends as a local limit, as in the row above. A bootstrap or maintained dial counts a failed attempt and waits its backoff ([03](03-reactor-discovery.md), section "Bootstrap dialer"; [09](09-node-integration-and-dual-stack.md), section "Upgrade dial"). |

A refusal blames nobody.

### 7.3 Conditions that never close or penalize

The node does not close a connection, refuse a block, or penalize a peer for:

- a coinbase with no gateway output, several, or a malformed one;
- a gateway ID that names no node, or a node the operator does not know;
- an ambiguous ranked gateway;
- a change of the ranking or the preferred set, including a member that leaves it;
- ordinary or ordinary inbound slots above their limits after the hold shrinks.

### 7.4 Startup errors

§6.2 lists the conditions under which the node refuses to start.

## 8. Constants and configuration

| Name | Value | Meaning |
|---|---|---|
| Gateway output script prefix | `6a 17 4d 52 01` | `OP_RETURN`, push 23, `MR`, version 1 (§3.1) |
| `GATEWAY_ID_LEN` | 20 B | Gateway ID size |
| Gateway output size | 25 B script, 34 B serialized | §3.1 |
| `QUALIFYING_DEPTH` | 10 blocks | Newest window height below the tip |
| `WINDOW_SECONDS` | 172,800 s (2 days) | Summed target spacing of the window |
| Target spacing | 150 s, 75 s, 25 s | Before Blossom, from Blossom, from NU7 (chain parameters) |
| `MAX_BLOCK_REORG_HEIGHT` | 1,000 blocks | Reorg reach in §4.3 |
| `MAX_TIME_SINCE_CHAIN_TIP` | 6 h | Mainnet synced condition |
| `MIN_GATEWAY_BLOCKS` | 10 | Smallest block count of a block-ranked gateway |
| `MAX_MINER_MESH_TEMPLATE_NODES` | 4 | Most template nodes in configuration |
| `MAX_PREFERRED_GATEWAYS` | 10 | Most funded places; most template nodes the network layer keeps |
| `MAX_RANKED_GATEWAYS` | 256 | Most ranked gateways |
| `STATE_READ_TIMEOUT` | 10 s | One tracker state read |
| `READ_RETRY_DELAY` | 5 s | Wait after a failed read or repair |
| `REPUBLISH_INTERVAL` | 60 s | Longest time between publications |
| `MAX_MOVED_NODE_IDS` | 1,024 | Most moves |
| Rollback recheck time | 30 s (`DEFAULT_ZAKURA_REDIAL_MAX_BACKOFF`) | §6.4 rule 5 |

Values that other documents own: the funded places `F` and the inbound share ([02](02-handshake-sessions-and-regulation.md)); the candidate-dialer dial cycle interval, the concurrent-dial limit and `MUTUAL_DIAL_GRACE` ([03](03-reactor-discovery.md)); `MAX_EARLIER_NODE_IDS` ([01](01-quic-transport-and-identity.md)).

Configuration keys:

| Key | Default | Rule |
|---|---|---|
| `mining.miner_mesh` | `false` | §6.1 |
| `mining.miner_mesh_gateways` | empty | At most one entry (§6.2) |
| `mining.miner_mesh_template_nodes` | empty | At most 4 entries, own gateway only (§6.2) |

The node also reads `mining.miner_address`, `network.p2p_stack`, `network.zakura.listen_addr`, `network.zakura_node_secret_key` and `network.identity_dir` (§6.1, §6.2), and `network.zakura.max_connections` and `network.zakura.peer_memory_budget_bytes`, which decide `cap` and `F` ([02](02-handshake-sessions-and-regulation.md)).

## 9. Invariants

1. A coinbase that the node builds while it announces holds one gateway output, after every other transparent output; otherwise it holds none.
2. A block names at most one gateway. A coinbase with zero gateway outputs, or with two or more, names none.
3. No consensus check and no peer penalty depends on a gateway output.
4. The recent-miner set holds at most one entry per height, and only heights in the current window.
5. After the node handles a reset, every recorded height at or above the lowest reachable height holds the best-chain block at that height as the repair saw it, or the node has forgotten it.
6. The ranking never contains the gateway ID that the local `NodeId` starts with.
7. Block-ranked gateways appear in the ranking only while the node is synced, and only with a block count of at least 10.
8. The applied ranking holds at most 256 entries, each gateway ID once.
9. `H <= F <= 10`.
10. The preferred set holds at most `H` distinct members, in rank order, each the node of an available, non-ambiguous ranked gateway.
11. An ambiguous ranked gateway never counts toward the hold and never fills a place.
12. One node fills at most one preferred place.
13. A change of the ranking or the preferred set never closes a connection.
14. No claim is granted while the total number of slots is at least `cap + H`.
15. No admission raises ordinary inbound above the inbound share, and no dial or ambiguity-making inbound proof raises ordinary slots above `cap`.
16. The preferred pass never dials a member that is connected, being dialed or in backoff, and dials a member whose `NodeId` is below the local `NodeId` only after the mutual-dial grace.
17. The preferred pass never dials a node for a ranked gateway that names two or more known nodes. The ordinary pass may dial those nodes as ordinary candidates.
18. The node keeps at most 1,024 moves and at most 30 earlier `NodeId`s per owner.

## Appendix A. Source map

Paths are under `crates/` unless stated.

| Section | Code |
|---|---|
| 3.1, 3.2 | `zakura-chain/src/miner_mesh/commitment.rs` (`MinerMeshCommitment`, `SCRIPT_OPCODES`, `PAYLOAD_PREFIX`, `PAYLOAD_LEN`, `from_coinbase_outputs`, `from_output`); `zakura-chain/src/miner_mesh/gateway_id.rs` (`GatewayId`, `GATEWAY_ID_LEN`, `from_node_id`, `node_id_bounds`, `FromStr`); `zakura-chain/src/miner_mesh/tests/vectors.rs` |
| 3.3 | `zakura-rpc/src/methods/types/transaction.rs` (`CoinbasePlan`, `CoinbasePlan::resource_usage`, coinbase build); `zakura-rpc/src/methods/types/get_block_template.rs` (`MinerParams::set_mesh_commitment`, `mesh_commitment`); `zakura-rpc/src/methods.rs` (`with_mesh_commitment`) |
| 3.4 | `zakura-network/src/zakura/bpv1/commitment.rs` (`COMMITMENT_SCRIPT_PREFIX`) |
| 4.1, 4.2 | `zakura-chain/src/miner_mesh/window.rs` (`window`, `QUALIFYING_DEPTH`, `WINDOW_SECONDS`); `zakura-chain/src/miner_mesh/recent_set.rs` (`RecentMinerSet`, `set_tip`, `record`, `snapshot`); `zakura-chain/src/parameters/network_upgrade.rs` (`target_spacings`) |
| 4.3 | `zakurad/src/components/miner_mesh/tracker.rs` (`Tracker::follow_tip`, `give_up_repair`, `forget_from`, `TipMove`); `zakura-chain/src/parameters/constants.rs` (`MAX_BLOCK_REORG_HEIGHT`) |
| 4.4 | `zakura-rpc/src/methods/types/get_block_template.rs` (`synced_to_tip`); `zakura-rpc/src/methods/types/get_block_template/constants.rs` (`MAX_TIME_SINCE_CHAIN_TIP`) |
| 4.5, 4.6 | `zakurad/src/components/miner_mesh/ranking.rs` (`ranking_channel`, `RankingPublisher`, `MIN_GATEWAY_BLOCKS`); `zakura-network/src/zakura/discovery/candidate_dialer/preferred.rs` (`MinerGatewayRanking`, `MinerGateway`, `rank_gateways`, `PreferredGatewayInput`); `zakura-network/src/zakura/transport/preferred_gateways.rs` (`RankedGateway::rank`, `GatewayRanking`, `PreferredGateways::form_with_incumbents`) |
| 5.1 | `preferred.rs` (`classify_gateways`, `dialer_standing`); `zakura-network/src/zakura/discovery/protocol/gateway_index.rs` (`GatewayIndex`); `zakura-network/src/zakura/discovery/protocol.rs` (`gateway_targets`, `gateway_target`, `dial_target`); `transport/gateway_match.rs` (`GatewayMatch`); `transport/proven_node.rs` (`ProvenNode`); `preferred_gateways.rs` (`RankedGateway::owned_by`, `owner_updates`); `transport/handshake_counts.rs` (`publish_gateway_ranking`, `owners`) |
| 5.2 | `preferred_gateways.rs` (`PreferredGateways::form_with_incumbents`, `members`, `places`, `GatewayStanding`, `GatewayPlace`, `MAX_PREFERRED_GATEWAYS`, `MAX_RANKED_GATEWAYS`) |
| 5.3 | `transport/handshake_counts/slots.rs` (`ConnectionSlots::claim`, `split`, `SlotSplit`, `SlotClass`, `SlotRefusal`) |
| 5.4 | `slots.rs` (`inbound_place_free`, `claim_under_new_ranking`, `check_reclassification`); `handshake_counts.rs` (`claim_inbound_connection`, `connected_ranking`); `zakura-network/src/zakura/handler.rs` (QUIC admission hook, `claim_inbound`, `refuse_inbound`) |
| 5.5 | `handler.rs` (`claim_dial_connection`, `claim_slot_with_ordinary_cap`, `ConnectionAdmissionGuard::outbound_connected`, `serve_reported_native_dial_connection`); `handshake_counts.rs` (`outbound_connected`); `slots.rs` (`settle_outbound`) |
| 5.6 | `zakura-network/src/zakura/discovery/candidate_dialer.rs` (`CandidateDialerIO::admit_round`, `publish_preferred_gateways`); `preferred.rs` (`admit_preferred_dials`, `DeferredDials`, `PreferredPass`, `MUTUAL_DIAL_GRACE`); `handler.rs` (`preferred_dial_permits`, `preferred_dial_capacity`, `held_places`) |
| 5.7 | `handshake_counts.rs` (`release_connection`, `slot_left`, `defer_gateway_rollbacks`); `preferred_gateways.rs` (`with_released`, `with_dialing`, `with_owners`, `preserve_inbound_places`, `retry_deferred`, `defer_dials`); `slots.rs` (`protect_inbound`) |
| 5.8 | `zakura-network/src/zakura/discovery/bootstrap.rs` (seed release) |
| 6.1, 6.2 | `zakurad/src/commands/start.rs` (`validate_miner_mesh_config`, `validate_miner_mesh_template_nodes`, `is_own_gateway`, `prefers_gateways`, `local_mesh_gateway`, `network_config_for_start`); `zakurad/src/components/miner_mesh/local_gateway.rs` (`LocalGateway`); `zakura-network/src/config.rs` (`pin_stable_zakura_identity`); `zakura-rpc/src/config/mining.rs` (`miner_mesh`, `miner_mesh_gateways`, `miner_mesh_template_nodes`, `MAX_MINER_MESH_TEMPLATE_NODES`, `gateway_ids`); `handler.rs` (`unfunded_always_preferred_warning`, `ZakuraLocalLimits::for_node`) |
| 6.3 | `tracker.rs` (`spawn`, `run`, `Step`, `next_unread`, `read_next`, `READ_RETRY_DELAY`, `REPUBLISH_INTERVAL`); `zakurad/src/components/miner_mesh/chain_reads.rs` (`read_block`, `best_chain_hash`, `STATE_READ_TIMEOUT`) |
| 6.4 | `transport/moved_ids.rs` (`MovedNodeIds`, `MAX_MOVED_NODE_IDS`, `learn`, `take_recheck`, `cooling_destination`, `earlier_ids_reaching`); `handler.rs` (`learn_move`, `DEFAULT_ZAKURA_REDIAL_MAX_BACKOFF`) |
| 6.6 | `zakura-rpc/src/methods.rs` (`get_miner_mesh_info`); `zakura-rpc/src/methods/types/miner_mesh_info.rs`; `transport/connection_places.rs` (`ConnectionPlaces::read`); `tracker.rs` (`record_metrics`, `gateway_metrics`) |

Code names for the terms of section 2: a template node is an "always-preferred" ID (`RankedGateway::always_preferred`); a preferred place is a "held place"; the preferred set is `PreferredGateways::set`; the recent-miner set is `RecentMinerSet`; standing is `GatewayStanding`; the RPC `state` is `GatewayPlace`; a move is a `LearnedMove`; an owner is a `ProvenNode` that holds an authenticated slot; the announced gateway is `LocalGateway::announced`.

## Appendix B. Implementation notes

1. **Inbound share after a ranking change.** Applying a ranking can leave ordinary inbound above the inbound share, for example when the node stops being synced and block-ranked members that called in become ordinary. Keeping inbound members (§5.7) helps only for previous members that stay in the ranking and stay available. The claim rule then refuses new inbound ordinary slots until the excess clears. This spec allows the excess.
2. **Funded places on every node.** `F` does not depend on the role. The QUIC endpoint's connection limits include `F` places on every node that runs the v2 stack ([02](02-handshake-sessions-and-regulation.md)). A node with an empty ranking still admits at most `cap` connections, because `H = 0`.
3. **Template node order.** The documentation of `MinerGatewayRanking` promises no order among always-preferred IDs. While the network layer holds at most 256 entries, each ranking that the node applies in a dial cycle lists template nodes in configuration order (§4.6 rule 5). Above 256 entries it orders template nodes by gateway ID (§4.5 rule 4). This spec requires that behavior.
4. **Test networks always synced.** On Testnet and Regtest a node that is still syncing ranks gateways from old blocks.
5. **Zero-count entries.** The network layer drops block-ranked entries with a block count of 0. The tracker never publishes such entries, so the rule has no effect.
6. **Partial counts during a repair.** After a repair forgets heights, the next publication counts fewer blocks until the tracker reads them again. A gateway near 10 blocks can leave the ranking for that time.
7. **Unfilled places admit unknown callers.** Each caller admitted before TLS through an unfilled preferred place costs a full TLS handshake even when it turns out to be ordinary. The handshake cadence of [02](02-handshake-sessions-and-regulation.md) bounds that cost.
8. **Genesis in the window.** While the chain is shorter than two days of blocks, the window starts at height 0. The genesis coinbase holds no gateway output.
9. **Warning source.** The third startup warning of §6.2 comes from the network endpoint at startup, so it counts the receive shares of the transaction-relay and BPv1 stream kinds when the node registers those services ([02](02-handshake-sessions-and-regulation.md), section "Peer memory budget and connection count").
10. **Dial settlement under discovery's ordinary cap.** A candidate-dialer dial settles under discovery's ordinary cap and that cap's inbound share, not under `cap` and its inbound share. At `max_connections` 92, the default seed lists make the headroom 9 on Mainnet and 4 on Testnet and Regtest. The cap and its inbound share are then 83 and 63 on Mainnet, and 88 and 66 on Testnet and Regtest, instead of 92 and 69. This spec requires the code's behavior.

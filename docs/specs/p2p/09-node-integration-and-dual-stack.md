# 09 — Node integration and dual stack specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/09](../../design/p2p/09-node-integration-and-dual-stack.md).

## 1. Scope

This document defines how a node runs the v2 services beside chain state, the block verifier, the transaction pool and the legacy TCP stack:

- which services a node starts, and when (section 3);
- the sync coordinator, which gives one owner at a time the right to apply blocks to chain state (section 4);
- the shared body claims, which keep block sync off the bodies, and header sync off the headers, of blocks that BPv1 fetches or is about to fetch (section 5);
- the dual stack: the upgrade handoff deadline, the upgrade dial, the legacy address-book refresh, the fallback to legacy chain sync and unconditional peers (section 6);
- the storage and configuration migrations that run at startup (section 7).

It relies on:

- [00](00-architecture-and-registry.md) for the stack-wide terms, the registry, the values of `network.p2p_stack` and the deprecated stack booleans;
- [02](02-handshake-sessions-and-regulation.md) for the `p2pv2up` messages and their rules, capability changes, registration, duplicates and the native startup checks;
- [01](01-quic-transport-and-identity.md) for `NodeId`, dial attempts and the QUIC dial timeouts;
- the reactor specs [03](03-reactor-discovery.md) to [07](07-reactor-bpv1.md) and [08](08-overlay-miner-mesh.md) for each service's own rules.

It does not cover the legacy Zcash protocol, block and transaction validity, or planned changes ([10](10-appendix-reserved-and-unmerged.md)).

### 1.1 Peer-observable rules

Almost everything in this document is local policy.
A peer can observe only these rules:

1. The node sets the legacy `NODE_P2P_V2` service bit only when it runs the v2 stack (section 6.1).
2. A legacy upgrade that does not register a native connection by the handoff deadline leaves the legacy TCP connection open (section 6.2).
3. The node offers the header-sync capability bit only while header demand is enabled. When it starts to offer the bit, it closes every registered connection once (section 3.5, and capability changes in [02](02-handshake-sessions-and-regulation.md)).
4. The node offers the transaction-relay and BPv1 capability bits only when it registers those services (section 3.4).
5. Block sync serves peers in every apply phase, and header sync serves peers whenever header demand is enabled, whatever the apply phase (section 4.4).
6. When the node's dial to a pinned unconditional peer's name ends in a legacy connection instead of a native one, the node closes that connection (section 6.7).

## 2. Terms

Stack-wide terms are in the glossary of [00](00-architecture-and-registry.md), among them header chain, body anchor, sync coordinator, pool, core pool, classic pool, upgrade dial, unconditional peer, legacy chain sync, body claim, grace hold, BPv1 window, metadata grace and block-sync fallback.

| Term | Definition |
|---|---|
| **header chain ready** | The state in which the header chain is attached to chain state and can admit headers. It requires a committed genesis block (section 3.5). |
| **apply phase** | Which component may apply blocks to chain state: legacy bootstrap, native, fallback draining, legacy fallback or failed (section 4.1). |
| **apply epoch** | A counter in the apply phase. It grows by one each time the apply phase becomes native after startup (section 4.2). |
| **yield** | The sync coordinator's signal, at the start of fallback draining, that native appliers stop waiting for the block verifier (section 4.3). |
| **header chain status** | The header chain's attachment state, which chain state publishes: detached (not attached), reconstructing (attaching and auditing the stored headers), ready, or failed. A fresh chain state has no stored header chain and stays detached until it commits genesis. |
| **header-chain epoch** | A counter in the header chain status. It grows by one when the header chain starts to reconstruct from the detached state. Header demand carries it, and the node renegotiates the header-sync capability at most once for each value (section 3.5). |
| **apply operation** | The sync coordinator's record of one block that a native applier submits to the block verifier. |
| **native applier** | A component that submits block bodies from v2 services to the block verifier: the block-sync driver and BPv1's verifier port. |
| **block-sync driver** | The node component that receives block sync's actions, queries chain state for needed bodies and submits fetched bodies to the block verifier. |
| **service demand** | What the sync coordinator lets header sync and block sync do. Header demand is enabled or disabled. Block demand is serve only or serve and apply. Block demand changes one rule: in serve and apply, a block-sync session that a local park closed reopens only when block sync has bodies to fetch. Block demand never stops the block-sync reactor from fetching bodies. |
| **fallback round** | One period during which legacy chain sync applies blocks while native appliers yield (section 6.6). |
| **fallback lease** | The sync coordinator's grant of block application to legacy chain sync for one fallback round. |
| **body claim** | See 00. Here it is the claim entry that BPv1 holds on a block hash. |
| **mark** | The body claims' record that the defer check found a live entry for a hash or installed a grace hold on it, or that BPv1 released the hash for a reason other than committed. A marked hash never gets a new grace hold while the mark lasts. |
| **release record** | The body claims' record that BPv1 gave up a body. A hash with a release record never gets a new body claim while the record lasts. |
| **upgrade handoff** | The part of a legacy handshake in which two mutually capable nodes move to a native connection (section 6.2). |
| **handoff deadline** | The time at which the upgrade handoff gives up and keeps the legacy TCP connection. |
| **upgrade hint** | The `NodeId` and the sorted, deduplicated socket addresses from a peer's `Accept`. |
| **ALPN floor** | A time during which the node starts no upgrade dial to one upgrade hint (section 6.4). |
| **liveness keeper** | The task that keeps an upgraded peer's legacy address-book entry live (section 6.5). |
| **pinned name** | An unconditional-peer DNS name prefixed with a `NodeId` (`<node id>@name:port`). |
| **bundled genesis** | A genesis block compiled into the node binary (section 3.6). |
| **announcement claim** | The block verifier's record of when a block was first announced. It ranks equal-work blocks and is not a body claim (section 5.6). |

## 3. Startup and service enablement

### 3.1 Stack selection

`network.p2p_stack` selects the legacy stack, the v2 stack or both (see the operating modes in [00](00-architecture-and-registry.md)).
In this document, "the v2 stack runs" means the resolved value is `zakura` or `dual`, and "the legacy stack runs" means it is `legacy` or `dual`.

### 3.2 Startup refusals

The node MUST refuse to start when any of these holds:

1. `mempool.implementation` is `classic` and the legacy stack does not run. The classic pool relays transactions only through legacy peers.
2. `zcashd_compat.enabled` is `true` (a zcashd node syncs from this node over legacy TCP) and the legacy stack does not run.
3. The block-sync throughput probe (`sync.debug_blocksync_throughput_target_height`) is set and the v2 stack does not run.
4. The Miner Mesh configuration is invalid, for example the node is its own gateway and the v2 stack does not run ([08](08-overlay-miner-mesh.md), section "Startup checks", lists every case). A node that names another node as its gateway may run on the legacy stack.
5. `network.unconditional_peers` contains a pinned name and the resolved stack is not `dual` (section 6.7).
6. A native startup check of [02](02-handshake-sessions-and-regulation.md) fails, for example `nat_traversal = true`.
7. With the v2 stack, the header chain reports a failed attachment or reconstruction (section 3.5).
8. With the v2 stack and `network.zakura.bpv1.enabled = true`, `network.zakura.bpv1` fails its bounds check ([07](07-reactor-bpv1.md)).
9. With the v2 stack, a startup read of chain state's tips fails, returns an unexpected response or takes more than 30 s, or the header chain reports ready without a snapshot.

Other configuration checks that do not involve the v2 stack also refuse startup.

### 3.3 Startup order

A node on the v2 stack starts in this order:

1. It opens chain state. On the v2 stack, chain state fills the header chain from committed blocks.
2. It reads the header chain's status and creates the sync coordinator: in legacy bootstrap at apply epoch 0 when the header chain is not ready, and in native at apply epoch 0 when it is ready.
3. It waits while the header chain attaches or reconstructs. The wait ends at once while the header chain is detached on a fresh chain state, which has no stored header chain. This wait has no deadline. The node logs a warning each time 30 s pass without a status change.
4. It builds the block verifier.
5. It resolves the pool (section 3.8) and decides which services to register (section 3.4).
6. It starts the legacy stack, if configured, and the v2 endpoint with its services. The v2 endpoint binds `network.zakura.listen_addr`.
7. It starts the block-sync driver under supervision (section 4.8).
8. It starts the pool, RPC, and the other node tasks.
9. It commits the bundled genesis block when chain state lacks a genesis block (section 3.6).
10. It starts legacy chain sync in its paused mode: it fetches genesis if needed, waits until the header chain is ready, hands block application to native, and then runs only the fallback watchdog (section 6.6).

A node that runs only the legacy stack skips steps 2, 3 and 7, and runs legacy chain sync normally.

### 3.4 Services on the v2 stack

| Service | The node registers it when | Notes |
|---|---|---|
| Discovery ([03](03-reactor-discovery.md)) | The v2 stack runs | |
| Header sync ([04](04-reactor-header-sync.md)) | The v2 stack runs | Its capability bit and sessions follow header demand (section 3.5). |
| Block sync ([05](05-reactor-block-sync.md)) | The v2 stack runs | It serves in every apply phase. It applies only in native (section 4.4). |
| Transaction relay ([06](06-reactor-tx-relay.md)) | The v2 stack runs, `network.zakura.tx_relay.enabled` is `true` and the pool is the core pool | |
| BPv1 ([07](07-reactor-bpv1.md)) | The v2 stack runs and `network.zakura.bpv1.enabled` is `true` | It does not wait for the header chain. Until the apply phase is native, its block submissions return local capacity (section 4.6). The body claims exist only when BPv1 is registered. |
| Miner Mesh ([08](08-overlay-miner-mesh.md)) | As 08 defines | |

The node offers a service's capability bit only when it registers the service.
The peer memory budget counts the BPv1 and transaction-relay shares only when those services are registered ([02](02-handshake-sessions-and-regulation.md)).

When the v2 stack runs and transaction relay does not, the node logs a warning at startup.

### 3.5 Header chain readiness and the header-sync capability

The header chain becomes ready when chain state has committed a genesis block and has attached the header chain to it.
A node that starts with an empty chain state therefore has header demand disabled until it commits genesis (section 3.6).

Header demand is enabled when, and only when, the header chain is ready. It never returns to disabled while the node runs.

While header demand is disabled, the node:

1. does not offer the header-sync capability bit in new control handshakes, so no peer can open a header-sync session with it;
2. opens no header-sync session;
3. refuses any header-sync session that a peer opens.

When header demand first becomes enabled for a header-chain epoch, the node starts offering the header-sync capability bit and closes every registered connection as [02](02-handshake-sessions-and-regulation.md) describes under capability changes.
Peers then reconnect and negotiate the bit.
The node does this at most once for each header-chain epoch.

### 3.6 Genesis

The node carries the genesis blocks of Mainnet, the default Testnet and Regtest.
It selects the bundled genesis block whose hash equals the network's genesis hash.
A configured network with another genesis block has no bundled genesis.

At startup, on every stack, when chain state lacks the genesis block and a bundled genesis exists, the node commits the bundled genesis through the block verifier.
On Regtest, `sync.debug_skip_regtest_genesis_self_seed = true` skips this commit.

When chain state still lacks genesis, legacy chain sync requests it from legacy peers.
Each attempt waits up to 45 s, and the next attempt starts 10 s later.
A node without the legacy stack gets no answer, so it keeps retrying until an operator submits genesis with `submitblock`.

### 3.7 A node without the legacy stack

When the legacy stack does not run, the node:

1. opens no legacy listener and makes no legacy outbound connections;
2. gives every caller of the legacy peer set a stub that is always ready and fails every request at once;
3. runs no legacy block gossip and no legacy inbound setup;
4. dials no unconditional peers (section 6.7);
5. never falls back to legacy chain sync. Its fallback watchdog only warns (section 6.6).

### 3.8 Mempool

The node runs one of two pools:

- the core pool, which serves transaction relay on the v2 stack;
- the classic pool, which relays only through legacy peers.

`mempool.implementation` selects the pool:

| Setting | v2 stack runs | v2 stack does not run |
|---|---|---|
| `default` | core | classic |
| `core` | core | core |
| `classic` | classic (`dual` only; transaction relay does not run; `zakura` refuses startup, section 3.2) | classic |

Transaction relay runs only with the core pool (section 3.4).

The core pool bounds its work with these values:

1. It holds at most 500 undecided transactions at once (pool slots).
2. Transaction relay holds at most 250 of those pool slots at once (relay pool slots). Re-admission after a pool reset holds at most 400.
3. One verification may take at most `T_VERIFY` = 60 s.
4. A transaction that waits for a missing parent waits at most `T_PARK` = 60 s, counted from when its input was first found missing.
5. Its change log holds 24,384 entries: the pool's 8,000 transactions plus a ring of 16,384 removals. A reader that falls further behind resynchronizes from a snapshot ([06](06-reactor-tx-relay.md)).

Cooldown gate: a pool verdict ([06](06-reactor-tx-relay.md)) decided at tip height `h` may start a transaction-relay cooldown only when the node is current and its verified tip height still equals `h`.
The **estimated network tip** is the height that the verified tip's height and block time predict for the current time at the target block spacing.
The node is current when legacy chain sync's status reports it close to the tip and the verified tip is within 100 blocks of the estimated network tip.
On a test network, the second condition holds whenever the node has a verified tip.
Until the core pool is built, no verdict may start a cooldown.

The pool turns on when the node has a verified tip and is current, or when the tip reaches `mempool.debug_enable_at_height`. On a network other than a test network, the pool turns off when the debug height does not hold and the estimated network tip is unknown or more than 1,000 blocks above the verified tip.
On Regtest the node sets `mempool.debug_enable_at_height = 0`.

## 4. Sync ownership

### 4.1 Apply phases

The sync coordinator holds one apply phase and one apply epoch.

| Phase | Owner of block application | Header demand | Block demand |
|---|---|---|---|
| legacy bootstrap | Legacy chain sync, for genesis only | Enabled when the header chain is ready | Serve only |
| native | Native appliers | Same | Serve and apply |
| fallback draining | Nobody: native appliers stop and the coordinator waits for their operations to end | Same | Serve only |
| legacy fallback | Legacy chain sync | Same | Serve only |
| failed | Nobody | Same | Serve only |

### 4.2 Transitions

| From | Event | To |
|---|---|---|
| (startup) | Header chain not ready | legacy bootstrap, apply epoch 0 |
| (startup) | Header chain ready | native, apply epoch 0 |
| legacy bootstrap at `e` | Legacy chain sync sees genesis committed and the header chain ready | native at `e + 1` |
| native at `e` | Legacy chain sync requests a fallback lease | fallback draining at `e` |
| fallback draining at `e` | No apply operation remains, queued or accepted | legacy fallback at `e` |
| fallback draining at `e` | 30 min pass and an apply operation remains | failed at `e` |
| fallback draining or legacy fallback at `e` | The fallback lease ends, or the request for it is abandoned | native at `e + 1` |
| any phase except failed | A native applier drops an accepted operation without a result, the coordinator's lock is poisoned, or the apply epoch cannot grow | failed at `e` |

Every other transition is illegal and leaves the phase unchanged.
The failed phase has no exit. The node stays in it until it restarts.

### 4.3 Apply operations

1. A native applier MUST queue an apply operation before it submits a body to the block verifier. The coordinator queues an operation only in native.
2. The applier then accepts the operation. The coordinator accepts it only in native, and only while nobody has asked to cancel it. A refused operation is cancelled.
3. An accepted operation ends with one result, and only one: committed, rejected or transferred to legacy.
4. When fallback draining begins, the coordinator asks every queued operation to cancel, marks every accepted operation as too late to cancel, and wakes every applier that waits for a yield.
5. A native applier that waits on the block verifier MUST also wait for the yield. On the yield it stops waiting for the verifier and ends the operation as transferred to legacy. Legacy chain sync uses the same verifier and chain state, so it can finish a commit that the verifier still holds.
6. During fallback draining the coordinator logs a warning every 60 s while operations remain.
7. Fallback draining ends only when every operation has ended, queued ones included. A queued operation ends when its applier drops it.
8. The coordinator refuses to queue an operation when it has no operation id left.

### 4.4 What each component does in each phase

| Component | legacy bootstrap | native | fallback draining, legacy fallback | failed |
|---|---|---|---|---|
| Block-sync driver | Returns each fetched body to block sync as a cancelled apply, which block sync retries | Applies bodies | Releases queued bodies as cancelled applies and transfers accepted ones | Returns each fetched body as a cancelled apply |
| BPv1 verifier port | Returns local capacity | Applies bodies | Transfers in-flight submissions, returns local capacity for new ones | Returns local capacity |
| Block-sync sessions | Serve; the reactor fetches the bodies that chain state reports as needed | Serve and fetch | Serve; the reactor keeps fetching bodies | Serve; the reactor keeps fetching bodies |
| Header sync | Follows header demand in every phase | | | |
| Legacy chain sync | Fetches genesis | Runs the fallback watchdog | Runs one fallback round (legacy fallback only) | Watchdog rounds fail to get a lease and are skipped |

### 4.5 Block-sync driver

The block-sync driver applies bodies in two classes: checkpoint bodies, at or below the highest checkpoint, and fully verified bodies above it.
It bounds applies in flight:

1. Checkpoint applies: at most 800 in flight. The driver clamps the checkpoint limit to 400 and doubles it, so the verifier can hold one complete checkpoint range while the next fills.
2. Fully verified applies: at most `sync.full_verify_concurrency_limit` (default 20).
3. A fully verified apply starts only while all applies together are below `sync.zakura_block_apply_concurrency_limit` (default 32). A checkpoint apply starts while all applies together are below the larger of that limit and 800.
4. The driver starts the first queued body whose class has room.

Each limit is at least 1.

Timeouts and state writes:

1. The driver never cancels a block commit for taking long. After 30 s it records the slow commit in the trace and keeps waiting.
2. Each needed-body query to chain state reads at most 4,000 heights per request, with a 30 s timeout per request. When the body anchor changes between requests, the driver reports the query as failed and block sync queries again.
3. Each body-unavailability, retry or restart record has a 30 s timeout. A failure is logged and dropped.
4. A consensus-invalid body record MUST become durable. The driver retries a stale write with the current version up to 3 times. When the record cannot be made durable (stale retries exhausted, the header chain refused the write because it could not stay within its retention limits, unexpected response, state error or a 30 s timeout), the driver stops the node (section 4.8).
5. When block sync closes its admission after a failure in its request or decoded-body accounting, the driver stops the node (section 4.8).
6. Block-sync serving reads ranges directly from chain state with no read timeout, holding the caller's serving work lease across the blocking database read and checking cancellation before starting so an abandoned read does not leak a serving slot.

On shutdown, the driver releases queued bodies, waits up to 30 s for accepted applies, then abandons the rest.

### 4.6 BPv1 submissions

BPv1 submits a body through its verifier port:

1. The port queues and accepts an apply operation. When the coordinator refuses, the port returns local capacity without calling the verifier.
2. The port waits up to 120 s (BPv1's verification deadline, [07](07-reactor-bpv1.md)) for the verifier, and also waits for the yield.
3. On the yield, the port ends the operation as transferred to legacy and returns local capacity.
4. On the timeout, the port returns local capacity and ends the operation as rejected.
5. A valid or duplicate block ends the operation as committed. Every other verdict ends it as rejected.

Local capacity never blames the peer and never marks the header invalid (07).

### 4.7 Header writes

The header-sync driver applies header batches through chain state.
It MUST NOT cancel a header write for taking long. Every 30 s it logs a warning and keeps waiting.
By contrast, runtime header-chain reads issued by header sync (locators, repair contexts, path leases, selected-chain containment checks and header validation leases) enforce a 30 s timeout (`ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT`).
It blames the supplying peer only when chain state rejects a header for its contextual difficulty or time rules. Every other refusal is a local error ([04](04-reactor-header-sync.md)).

BPv1 admits single headers through the same path.
When chain state already holds the header, the admission reports it as known.
When chain state lacks its parent, the admission reports a missing parent.
After a local error, the admission checks again whether a concurrent admission stored the header, and reports it as known when one did.

### 4.8 Node-stopping events

The node stops with an error when:

1. the block-sync driver exits while the node is not shutting down;
2. header sync reports a fatal event;
3. fallback draining does not finish within 30 min (legacy chain sync returns the error);
4. chain state's block writer, the task that commits blocks, fails;
5. legacy chain sync returns an error, for example when the header chain reports failed while legacy chain sync waits for it to become ready (section 3.3, step 10).

The node also stops when any other supervised node task ends, among them the RPC servers, legacy block and transaction gossip, the pool tasks, the Miner Mesh tracker ([08](08-overlay-miner-mesh.md)) and the internal miner. It stops with the task's error, or without an error when the task returned normally.

The failed phase alone does not stop the node (Appendix B, note 1).

## 5. Body claims

The body claims are node-scoped.
They exist only when BPv1 is registered.
When they do not exist, header sync and block sync skip every check in this section.

### 5.1 Entries

Each block hash has at most one live entry:

| Kind | Held by | Made by | Extendable |
|---|---|---|---|
| body claim | BPv1 | BPv1 (section 5.3, rule 1) | Yes |
| grace hold | Block sync or header sync, for BPv1 | The defer check (section 5.3, rule 4) | No |

An entry is live while `now` is before its expiry.

The table also keeps:

- marks, at most 1,024 hashes, each with the window's upper bound `high` when it was recorded (a later mark of the same hash keeps the larger value);
- release records, at most 1,024 hashes, each with the window's upper bound `high` at the release (a later release of the same hash keeps the larger value);
- a mark watermark and a release watermark, which stand in for the hashes that the caps refused;
- the window (section 5.2);
- the set of peers with a live BPv1 session.

### 5.2 BPv1 window and metadata grace

BPv1 computes the window `(low, high]` and the metadata grace, and publishes them to the table before it applies each step's claims ([07](07-reactor-bpv1.md), section "Window and metadata grace"). BPv1 sets `low = top − 16`, at least 0, and `high = verified tip + 16`, where `top` is the highest height BPv1 has seen ([07](07-reactor-bpv1.md)). The depth 16 is fixed.

A height `h` lies in the window when `low < h ≤ high`.
The window is empty when `high ≤ low`, as while the node catches up.
Before BPv1 publishes a window, a claim fails only when its deadline has passed or a live body claim exists, and the table makes no grace hold, mark or release record.

When BPv1 publishes a window, the table drops every mark and release record whose recorded height is at or below the new `low`, and clears each watermark at or below it.

### 5.3 Operations

1. **Claim** (BPv1, before it admits a block's header). The claim fails when `now` is at or past the deadline, a live body claim exists, the published window is empty, the hash has a release record, or the release watermark is set. Otherwise it installs a body claim with the deadline. It replaces an expired entry or a live grace hold.
2. **Extend** (BPv1). It moves a live body claim's expiry later. It never shortens one and never extends a grace hold. Without a live body claim it has no effect.
3. **Release** (BPv1), with a reason: committed, block-sync fallback ([07](07-reactor-bpv1.md)), retired, failed metadata or pending metadata.
   - Every reason removes the hash's entry, a grace hold included. A release acts the same way whether or not BPv1's claim on the hash succeeded.
   - Every reason except committed marks the hash and wakes block sync and header sync (section 5.5).
   - Block-sync fallback, retired and failed metadata also write a release record, so BPv1 cannot claim the body again while the window holds it. When the record cap is full, the release watermark rises to the window's `high` instead.
   - Pending metadata writes no release record, so BPv1 can claim the body again when it retries the metadata ([07](07-reactor-bpv1.md), section "Metadata with a missing parent").
4. **Defer check** (`defer(hash, h)`, asked by block sync for a needed body and by header sync for a header-sync offer ([04](04-reactor-header-sync.md)) from a BPv1 peer):
   1. A live body claim → defer. The hash is marked.
   2. A live grace hold and `h` in the window → defer. The hash is marked.
   3. A live grace hold and `h` outside the window → mark the hash, remove the hold, wake the components that wait on it, do not defer.
   4. The hash is marked → raise its mark to the window's current `high`, and do not defer.
   5. The mark cap is full, `h` is at or below the mark watermark, or no BPv1 session is live → do not defer.
   6. `h` is outside the window → do not defer.
   7. Otherwise → install a grace hold that expires after the window's metadata grace, mark the hash, and defer.
5. **Check** (block sync, when a routine takes work). A live entry of either kind means "skip".
6. **Guarded write** (block sync, before it writes a request frame). Under the table lock, block sync starts the write only when no hash in the request has a live entry.

A marked hash never gets a new grace hold, so while its mark lasts a grace hold delays a body or a header at most once, by one metadata grace.

Reason for the release record: a peer could otherwise keep resending BPv1 metadata that fails, and keep block sync off the body.

### 5.4 Use by each service

| Service | Uses |
|---|---|
| BPv1 ([07](07-reactor-bpv1.md)) | Claims before it admits a header. Extends when the BPv1 commitment check passes ([07](07-reactor-bpv1.md)) and when it submits for verification. Releases with the reason of the block's outcome. The first repair round releases with reason block-sync fallback ([07](07-reactor-bpv1.md), section "Repair and block-sync fallback"). Records each BPv1 session's start and end. |
| Header sync ([04](04-reactor-header-sync.md), BPv1 hold) | Asks the defer check before it stages an offer from a peer with a live BPv1 session, at that peer's height. |
| Block sync ([05](05-reactor-block-sync.md)) | Asks the defer check when it fills its work queue, the check when a routine takes work, and the guarded write before each request frame. |

### 5.5 Wakeups

The table wakes the components that wait on it (block sync and header sync) when:

- a release has a reason other than committed;
- a new entry expires earlier than every entry in the table, expired entries that no prune has removed included;
- a prune removes an expired entry;
- the defer check removes a grace hold outside the window.

On each wakeup, block sync queries its needed bodies again and re-arms its expiry timer.
Extending a claim does not wake anyone: a waiting component's timer fires at the earlier expiry, finds the claim still live, and re-arms.

### 5.6 Announcement claims

Announcement claims are separate from body claims.
They decide which of two equal-work blocks the block verifier prefers, by the order in which the node first learned of each block.
The header-sync driver records one for each valid header of a batch at height 1 or 2 above the highest verified tip that the verifier has seen, before it waits for the header write, and keeps it only when chain state accepts the header.
Legacy `inv` messages and legacy `block` headers record them too.
A claim keeps its order for 2 s. The verifier holds at most 64 header claims and refuses new ones when full. Legacy `inv` and `block` sightings use a separate table of at most 5,000 entries, each kept for 4 s.
These rules are local policy of the block verifier. They change no message.

## 6. Dual stack

### 6.1 Upgrade decision

The node sets `NODE_P2P_V2` (bit 24, [00](00-architecture-and-registry.md), section "Legacy service bits") in its legacy `version` message when, and only when, it runs the v2 stack. A legacy connection that the node opens outside its peer set, with no connection metadata (an isolated connection), never sets it and never upgrades.
After the legacy `version` and `verack` exchange, the node attempts the upgrade when it runs the v2 stack and the peer's `version` sets `NODE_P2P_V2`.
[02](02-handshake-sessions-and-regulation.md) defines the `Init`, `Accept` and `Reject` messages and each side's checks. The resulting QUIC connection uses the native control handshake (`handshake_path = 1`) with all-zero upgrade nonces and transcript ([02](02-handshake-sessions-and-regulation.md)).

The handoff has three outcomes:

| Outcome | Condition | Legacy TCP connection |
|---|---|---|
| Upgraded | A native connection of the peer's `NodeId` registers after the handoff starts and before the handoff deadline. On the TCP initiator, this handoff must also have started the upgrade dial. | Closed |
| Duplicate | When the handoff starts, the peer's `NodeId` already has a registered connection, or another upgrade handoff already waits for it. On the TCP initiator, also: an upgrade dial to the `NodeId` was already running, and the `NodeId` registers before the handoff deadline. | Closed |
| Legacy kept | Any other end, including the handoff deadline, a failed dial, an ALPN floor, an invalid `NodeId` and a missing local endpoint | Kept. The legacy handshake continues. |

A `p2pv2up` payload that fails to decode closes the legacy connection instead ([02](02-handshake-sessions-and-regulation.md)).

### 6.2 Handoff deadline

Each legacy handshake has a deadline 3 s (`HANDSHAKE_TIMEOUT`) after it starts.
An outbound handshake starts before its TCP connect, so the connect and the handshake share the 3 s.
An inbound handshake starts after the accept.

The handoff deadline is 200 ms (`ZAKURA_UPGRADE_FALLBACK_MARGIN`) before the handshake deadline.
Reason: a QUIC dial that never completes, as behind a firewall that drops UDP, would otherwise reach the handshake deadline and lose the working TCP connection too. The 200 ms covers the local steps that follow a Legacy kept outcome.

1. The TCP initiator starts a wait for the peer's native registration, starts the upgrade dial to the upgrade hint (section 6.3), and waits until the handoff deadline.
2. The TCP responder sends `Accept` and waits until the handoff deadline for a native connection from the initiator's `NodeId` to register.
3. When the deadline passes first, the handoff ends as Legacy kept. The TCP initiator cancels the upgrade dial that this handoff started.

### 6.3 Upgrade dial

The TCP initiator maintains the native connection with an upgrade dial:

1. The node runs at most one upgrade dial per `NodeId`. A handoff that finds one running does not start another.
2. A failed dial attempt waits a backoff before the next. The backoff starts at 1 s and doubles to at most 30 s.
3. The dial stops after 6 consecutive failed attempts, about 90 s after the peer stops answering. The waits are then 1, 2, 4, 8 and 16 s, so the 30 s cap does not bind.
4. A connection that stays up 60 s after it registered counts as healthy. It resets the backoff and the failure count. A connection that ends sooner counts as a failed attempt.
5. When a healthy connection drops, the dial dials again at once.
6. An attempt that fails on one of this node's own limits before it sends the peer anything does not count. The dial retries after 1 s and keeps its backoff.
7. When the peer's `NodeId` is already registered, the dial starts no attempt. It waits for that registration to end and scores it like its own connection.
8. A backoff ends early when the peer's `NodeId` registers from another connection.
9. The dial stops at the first ALPN mismatch and starts the ALPN floor (section 6.4).
10. A cancelled dial starts no new attempt. Its attempt in flight may run for one dial bound: the larger of 10 s and `(n − 1) × dial_stagger_ms + handshake_timeout_secs` for the hint's `n` addresses ([01](01-quic-transport-and-identity.md), section "Dialing"), plus the 10 s control-handshake deadline ([02](02-handshake-sessions-and-regulation.md), section "Sequence and deadlines"). When `handshake_timeout_secs` is unset, the QUIC idle timeout replaces it. When that attempt registers a connection within the bound, the node serves the connection until it ends, and the dial then ends. Otherwise the dial ends when the bound runs out.
11. When the dial ends, the node forgets the peer metadata it kept for reconnects, and the liveness keeper stops.

Reason: the peer chose the dialed addresses, so a dial must not live forever.
The TCP responder never dials.

### 6.4 ALPN floor

When an upgrade dial ends on an ALPN mismatch, the node starts no upgrade dial to the same upgrade hint for 600 s.
The floor keys on the whole upgrade hint, not only the `NodeId`.
Reason: an ALPN mismatch fails before TLS proves the `NodeId`, so a key on the `NodeId` alone would let any legacy peer block upgrades to another node.

### 6.5 Liveness keeper

After an upgrade in which the node was the TCP initiator, the legacy stack no longer hears from the peer over TCP.
Its crawler would otherwise dial the peer again once the address-book entry ages past 119 s (`MIN_PEER_RECONNECTION_DELAY`), repeat the upgrade, and replace the native connection.

The liveness keeper:

1. marks the peer's legacy address as responded at once, then every 45 s;
2. runs for as long as the upgrade dial lives, across native reconnects;
3. stops when the upgrade dial ends or the address book closes.

45 s MUST stay below 119 s.

### 6.6 Fallback to legacy chain sync

Legacy chain sync runs a watchdog on every node with the v2 stack. It polls every 10 s.

1. Each poll records the sync gap, the best header height minus the verified tip height (at least 0).
2. **Tip stall.** When the verified tip has not grown for 60 polls (10 min), a `dual` node starts a fallback round. A `zakura` node logs a warning and keeps waiting. It warns again after each further 60 polls.
3. **Probe** (`dual` only). When the sync gap is at most 2, or either height is unknown, and the verified tip has not grown for 3 polls, the watchdog probes legacy peers on every poll until the tip grows:
   1. It sends 3 legacy `getheaders` requests with the node's block locator, each to a peer the legacy peer set picks.
   2. A response supports fallback when two linked headers at the verified tip + 1 and + 2 extend the verified tip and both have valid proof of work, or when a response holds a run of at least 64 headers that chain state lacks, each linked to the header before it. The run's first header links to the response's previous header, which chain state has, or, when the run starts the response, to a block in chain state.
   3. The watchdog starts a fallback round only when a response supports fallback and the verified tip did not change during the probe.
   4. When the two-header extension supported it, the round's target is the verified tip + 2. Otherwise the round has no target.
4. **Fallback round.**
   1. Legacy chain sync requests the fallback lease (section 4.2). When fallback draining exceeds 30 min, the node stops (section 4.8). Any other refusal is logged, and the round is skipped.
   2. It runs one legacy chain sync pass. It runs a second pass only when the round has a target, the first pass grew the tip, and the tip is still below the target.
   3. It ends the fallback lease, and the phase returns to native at the next apply epoch.
   4. It resets the tip-stall and probe counters. A round skipped in step 1 resets them too.

A fallback round reaches only peers with a legacy TCP connection: legacy-only peers, and capable peers whose upgrade handoff ended as Legacy kept.
Native peers carry no legacy messages.
During the round, header sync and block sync keep serving native peers (section 4.4).

### 6.7 Unconditional peers

`network.unconditional_peers` lists peers that the legacy stack keeps connected.
Only the legacy stack dials them. A node without the legacy stack dials none of them. Its transaction relay (rule 7) and its pool still exempt the listed addresses and ranges. Its DNS names never resolve, so they exempt no address.

1. An entry is an IP address, an `IP:port`, a CIDR range, a `name:port`, or a pinned name `<node id>@name:port`. A port MUST be non-zero. A CIDR range with host bits set is invalid. An IPv4 entry also matches the IPv4-mapped IPv6 form of the same address. The node never dials a range of several addresses, but every address in a range is exempt from bans (rule 2).
2. The node never bans an unconditional peer. It still applies the per-IP connection limit, and still disconnects the peer on protocol errors or inbound overload.
3. Each dialed single-address entry and each name adds one outbound slot and one inbound slot above the connection limits. Only dialed addresses can use the added inbound slots. An entry that is this node's own listener, or that the network does not allow as an outbound address, is not dialed and adds no slots.
4. When no connection to an entry is open, the node dials it. Each attempt doubles the delay before the next one, from 1 s up to 10 min. Every attempt but the first also waits a random 0 to 2 s. A connection that lasts 60 s resets the delay. Dials start at least 100 ms apart.
5. The node checks the entries every 1 s.
6. The node looks up a DNS name before each dial, and never while that peer is connected. At most 32 lookups run at once. Each lookup has a 5 s timeout. A failed lookup reuses the last address. After a lookup, the node dials the address that follows the last dialed address in the answer, or the first one. A lookup that finds 32 lookups running fails at once.
7. Transaction relay matches unconditional entries against each v2 session's address and never charges a matching session ([06](06-reactor-tx-relay.md)).

Pinned names:

1. A pinned name requires the resolved stack `dual` (section 3.2).
2. A pinned name gives no address until a native connection proves the pinned `NodeId`. The proving connection is the one registered under that `NodeId`. Without one, it is the earliest-registered native connection whose handshake proved the pinned `NodeId` as an earlier `NodeId` of the peer ([01](01-quic-transport-and-identity.md)).
3. The IP of the proving connection counts as the name's address, and the peer counts as connected.
4. A dial to a pinned name that ends in a legacy connection cannot prove the `NodeId`. The node closes that connection and dials the name's next address later. It warns once until the peer next proves its `NodeId`.
5. When the proof comes from an earlier `NodeId`, the node warns once and asks for the new `NodeId`.

## 7. Storage and configuration migrations

### 7.1 Retired seed node IDs

An earlier release identified the default seeds by older `NodeId`s.
The node carries a table that maps each retired seed `NodeId` to the seed's current `NodeId` (12 seeds).

At startup, before the network starts:

1. In `network.zakura.bootstrap_peers`, the node replaces each entry `retired@addr` with `current@addr`, unless the list already names the current `NodeId`. It keeps entries that do not parse.
2. It writes the same replacements to the configuration file in place, and keeps the file's identity. It skips the write when the file is read-only, changed since it was read, or cannot be verified.
3. It warns about each replacement that the file did not contain, for example one from an environment override.
4. None of these steps stops startup. When the file cannot be rewritten, the node still dials the current IDs.

On a network other than Mainnet, a bootstrap list that equals the Mainnet default list, with retired or current IDs, is replaced by the network's own default list.

### 7.2 Discovery sequence file

An earlier release named the discovery sequence file after the node's Ed25519 key: `<network>.<key hex>.zakura-discovery-sequence`.
This release names it after the `NodeId`: `<network>.<node id>.zakura-discovery-sequence`, in the identity directory.

Before discovery starts, the node renames the old file to the new name when the old file exists and the new one does not.
A second start changes nothing.
When the rename fails, the node logs the failure and starts without the file ([03](03-reactor-discovery.md) describes that case).

### 7.3 Settings that moved

- The deprecated booleans `network.legacy_p2p` and `network.v2_p2p` load as [00](00-architecture-and-registry.md) describes.
- `network.zakura.nat_traversal = true` refuses startup ([02](02-handshake-sessions-and-regulation.md)).

## 8. Constants and configuration

| Name | Value | Section |
|---|---|---|
| `network.zakura.listen_addr` | Default `0.0.0.0:8234`. When code sets no address, the endpoint binds `127.0.0.1:0` and `[::1]:0`. | 3.3 |
| `network.zakura.bpv1.enabled` | Default `true` | 3.4 |
| `network.zakura.tx_relay.enabled` | Default `true` | 3.4 |
| `mempool.implementation` | Default `default` | 3.8 |
| `mempool.debug_enable_at_height` | Default unset. Regtest sets `0`. | 3.8 |
| `sync.debug_skip_regtest_genesis_self_seed` | Default `false` | 3.6 |
| `network.unconditional_peers` | Default empty | 6.7 |
| `sync.full_verify_concurrency_limit` | Default 20, at least 1 | 4.5 |
| `sync.zakura_block_apply_concurrency_limit` | Default 32, at least 1 | 4.5 |
| Checkpoint applies in flight | 800 (2 × 400) | 4.5 |
| Header-chain attachment warning interval | 30 s | 3.3 |
| Genesis request timeout, retry delay | 45 s, 10 s | 3.6 |
| `MAX_PENDING` | 500 pool slots | 3.8 |
| `MAX_RELAYED` | 250 relay pool slots | 3.8 |
| `MAX_READMITTING` | 400 pool slots | 3.8 |
| `T_VERIFY`, `T_PARK` | 60 s, 60 s | 3.8 |
| `CHANGE_LOG_CAPACITY` | 24,384 entries | 3.8 |
| `MAX_ESTIMATED_DISTANCE_TO_ENABLE` | 100 blocks | 3.8 |
| `LEGACY_FALLBACK_APPLY_DRAIN_DEADLINE` | 30 min | 4.2 |
| Fallback-draining warning interval | 60 s | 4.3 |
| `ZAKURA_BLOCK_SYNC_DRIVER_TIMEOUT` | 30 s | 4.5 |
| `ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT` | 30 s | 3.2, 4.7 |
| `MAX_BLOCK_REORG_HEIGHT` | 1,000 blocks; the pool turns off beyond it | 3.8 |
| `MAX_HEADER_SYNC_HEIGHT_RANGE` | 4,000 heights per needed-body request | 4.5 |
| `MIN_OUTBOUND_PEER_CONNECTION_INTERVAL` | 100 ms | 6.7 |
| `BODY_INVALID_STALE_REFRESH_LIMIT` | 3 | 4.5 |
| BPv1 submission timeout | 120 s (07) | 4.6 |
| `MAX_SEEN` | 1,024 hashes, for marks and for release records | 5.1 |
| BPv1 metadata grace | `min(2 × median RTT + 250 ms, 1 s)` | 5.2 |
| Announcement claim deadline, height limit, capacity | 2 s, 1 or 2 above the highest verified tip seen, 64 header claims; legacy sightings 4 s and 5,000 entries | 5.6 |
| `HANDSHAKE_TIMEOUT` | 3 s | 6.2 |
| `ZAKURA_UPGRADE_FALLBACK_MARGIN` | 200 ms | 6.2 |
| Upgrade dial backoff | 1 s, doubling to 30 s; 1 s retry after a local limit | 6.3 |
| `ZAKURA_UPGRADE_REDIAL_MAX_ATTEMPTS` | 6 consecutive failed attempts | 6.3 |
| Healthy connection | 60 s | 6.3 |
| `ZAKURA_ALPN_MISMATCH_BACKOFF` | 600 s | 6.4 |
| `ZAKURA_LIVENESS_REFRESH_INTERVAL` | 45 s | 6.5 |
| `MIN_PEER_RECONNECTION_DELAY` | 119 s | 6.5 |
| `ZAKURA_BODY_SYNC_STALL_POLL` | 10 s | 6.6 |
| `ZAKURA_BODY_SYNC_STALL_TIMEOUT` | 10 min (60 polls) | 6.6 |
| `ZAKURA_NEAR_TIP_GAP` | 2 blocks | 6.6 |
| `ZAKURA_LEGACY_PROBE_STALL_POLLS` | 3 polls | 6.6 |
| `FANOUT` | 3 requests | 6.6 |
| `ZAKURA_LEGACY_BEHIND_THRESHOLD` | 64 headers | 6.6 |
| Passes per fallback round | 1, or 2 with a target | 6.6 |
| `UNCONDITIONAL_PEER_CHECK_INTERVAL` | 1 s | 6.7 |
| `MIN_UNCONDITIONAL_PEER_REDIAL_DELAY`, `MAX_UNCONDITIONAL_PEER_REDIAL_DELAY` | 1 s, 10 min | 6.7 |
| `MAX_UNCONDITIONAL_PEER_REDIAL_JITTER` | 2 s | 6.7 |
| `UNCONDITIONAL_PEER_HEALTHY_CONNECTION` | 60 s | 6.7 |
| `MAX_UNCONDITIONAL_PEER_LOOKUPS_IN_FLIGHT` | 32 | 6.7 |
| `DNS_LOOKUP_TIMEOUT` | 5 s | 6.7 |

## 9. Invariants

1. At most one component owns block application at any time: native appliers only in native, legacy chain sync only in legacy bootstrap and legacy fallback.
2. Legacy chain sync applies a fallback block only after every apply operation of the previous native apply epoch has ended.
3. Every accepted apply operation ends with one result and no more, or the phase becomes failed.
4. The apply epoch never decreases. Native ownership at a new apply epoch never accepts an operation queued under an old apply epoch.
5. Header demand is enabled when, and only when, the header chain is ready.
6. The node offers the header-sync capability bit only while header demand is enabled.
7. Block sync serves peers in every apply phase. Header sync serves peers whenever header demand is enabled, whatever the apply phase.
8. A block hash never has two live entries in the body claims.
9. A hash gets at most one grace hold while its mark lasts.
10. BPv1 never claims a body that it released for block-sync fallback, retirement or failed metadata while the release record or the release watermark covers it.
11. Block sync never writes a request frame for a body with a live entry.
12. A failed upgrade handoff never closes a working legacy TCP connection, except after a `p2pv2up` decode failure.
13. The node runs at most one upgrade dial per `NodeId`, and no upgrade dial lives past 6 consecutive failures.
14. The liveness keeper never outlives its upgrade dial.
15. A pinned unconditional name never exempts an address that no native connection proved.

## Appendix A. Source map

| Section | Code |
|---|---|
| 3.2 Startup refusals | `crates/zakurad/src/commands/start.rs` (`validate_mempool_config`, `validate_debug_blocksync_throughput_config`, `validate_miner_mesh_config`), `crates/zakurad/src/commands/start.rs` (`override_config`), `crates/zakura-network/src/config.rs` (pinned-name check), `crates/zakura-network/src/zakura/handler.rs` (`ZAKURA_NAT_TRAVERSAL_REMOVED`) |
| 3.3 Startup order | `crates/zakurad/src/commands/start.rs` (`StartCmd::start`), `crates/zakurad/src/commands/start/zakura/header_sync_driver.rs` (`zakura_header_sync_driver_startup`, `wait_for_header_runtime`) |
| 3.4 Services | `crates/zakurad/src/commands/start.rs`, `crates/zakurad/src/commands/start/zakura/bpv1_wiring.rs` (`build_bpv1_service`), `crates/zakura-network/src/zakura/handler.rs` (`spawn_zakura_endpoint_with_header_sync_driver`) |
| 3.5 Header readiness | `crates/zakura-state/src/service.rs`, `crates/zakura-state/src/service/write.rs` (`attach_header_chain_if_genesis_is_committed`), `crates/zakura-node-services/src/sync_lifecycle.rs` (`SyncServiceDemand::from_phases`), `crates/zakura-network/src/zakura/handler.rs` (`HeaderCapabilityEpochs`, `enable_header_sync_and_renegotiate`), `crates/zakura-network/src/zakura/header_sync/service.rs` (`session_demand`, `wants_peer`) |
| 3.6 Genesis | `crates/zakura-chain/src/block/genesis.rs` (`bundled_genesis_block`), `crates/zakurad/src/commands/start.rs`, `crates/zakurad/src/components/sync.rs` (`request_genesis`) |
| 3.7 No legacy stack | `crates/zakura-network/src/peer_set/no_legacy_peers.rs` (`NoLegacyPeers`), `crates/zakura-network/src/peer_set/initialize.rs` |
| 3.8 Mempool | `crates/zakurad/src/components/mempool/config.rs` (`Implementation::resolve`), `crates/zakura-node-services/src/mempool/port.rs` (`MAX_PENDING`, `MAX_RELAYED`, `MAX_READMITTING`, `T_VERIFY`, `T_PARK`, `CHANGE_LOG_CAPACITY`), `crates/zakurad/src/components/mempool/core/activation.rs` (`Currentness::may_cool`), `crates/zakurad/src/components/mempool/core/mod.rs` (`TxRelayPort`) |
| 4.1–4.3 Coordinator | `crates/zakurad/src/commands/start/zakura/coordinator.rs` (`SyncCoordinator`, `acquire_legacy_fallback`, `LegacyFallbackLease`, `AcceptedBlockApplyOperation`), `crates/zakura-node-services/src/sync_lifecycle.rs` (`ApplyPhase`, `ApplyTransition`) |
| 4.5 Block-sync driver | `crates/zakurad/src/commands/start/zakura/block_sync_driver.rs` (`drive_block_sync_actions`, `drain_pending_block_applies`, `persist_consensus_body_invalid`, `commit_block_sync_body_with_stall_trace`, `query_block_sync_needed_blocks`), `crates/zakurad/src/components/sync.rs` (`Config`) |
| 4.6 BPv1 submissions | `crates/zakurad/src/commands/start/zakura/bpv1_wiring.rs` (`RouterBlockVerifierAdapter`) |
| 4.7 Header writes | `crates/zakurad/src/commands/start/zakura/header_sync_driver.rs` (`apply_header_target`, `wait_for_header_target_apply`, `classify_header_apply_failure`, `admit_exact_header`) |
| 4.8 Stopping events | `crates/zakurad/src/commands/start.rs` (`supervise_block_sync_driver`, `BlockSyncDriverExitGuard`, `handle_header_sync_fatal_event`) |
| 5 Body claims | `crates/zakura-node-services/src/body_claims.rs` (`SharedBodyClaims`, `Bpv1Window`, `BodyClaimRelease`), `crates/zakura-network/src/zakura/bpv1/blocks.rs` (`BlockTable::window`), `crates/zakura-network/src/zakura/bpv1/ports.rs`, `crates/zakura-network/src/zakura/block_sync/` (reactor, work queue, request write), `crates/zakura-network/src/zakura/header_sync/reactor.rs` |
| 5.6 Announcement claims | `crates/zakura-consensus/src/block/receipt/claims.rs` (`AnnouncementClaims`), `crates/zakurad/src/commands/start/zakura/header_sync_driver.rs` (`begin_announcement_claims`) |
| 6.1, 6.2 Handoff | `crates/zakura-network/src/peer/handshake.rs` (`should_attempt_zakura_upgrade`, `upgrade_to_zakura_handshake`, `run_initiator_upgrade`, `run_responder_upgrade`), `crates/zakura-network/src/constants.rs`, `crates/zakura-network/src/config.rs` (`handshake_services`) |
| 6.3, 6.4 Upgrade dial | `crates/zakura-network/src/zakura.rs` (`ZakuraHandshakeConnector`, `UpgradeDialCancelGuard`), `crates/zakura-network/src/zakura/handler.rs` (`start_upgrade_native_dial`, `run_upgrade_dial`, `upgrade_hint`, `ZAKURA_UPGRADE_REDIAL_MAX_ATTEMPTS`), `crates/zakura-network/src/zakura/discovery/redial.rs` (`RedialPolicy::maintain_bounded`) |
| 6.5 Liveness keeper | `crates/zakura-network/src/zakura.rs` (`spawn_legacy_liveness_keeper`, `run_legacy_liveness_keeper`) |
| 6.6 Fallback | `crates/zakurad/src/components/sync.rs` (`bootstrap_genesis_then_pause`, `zakura_watchdog_action`, `legacy_peers_blocks_ahead`, `run_legacy_fallback_round`) |
| 6.7 Unconditional peers | `crates/zakura-network/src/config.rs` (`unconditional_peers`), `crates/zakura-network/src/peer_set/initialize/unconditional_peers.rs`, `crates/zakura-network/src/peer_registry.rs` (`native_connection_proving`) |
| 7.1 Seed IDs | `crates/zakura-network/src/zakura/retired_seed_node_ids.rs`, `crates/zakurad/src/config/retired_seed_ids.rs` (`replace_retired_seed_ids`), `crates/zakura-network/src/zakura/handler.rs` (`ZakuraConfig::apply_network_defaults`) |
| 7.2 Sequence file | `crates/zakura-network/src/config/cache_dir.rs` (`move_legacy_zakura_discovery_sequence_file`) |

## Appendix B. Implementation notes

1. The failed phase does not stop the node. Native appliers stop, every later fallback round fails to get a lease and is skipped with a warning, and the verified tip stops growing until a restart. In the failed phase, the block-sync driver's wait for native ownership returns at once on every loop, so the driver appears to loop without waiting. This spec describes that behavior. A node that stops with an error when the phase becomes failed also conforms, because the phase is local policy.
2. The block-sync driver clamps the configured checkpoint limit to 400 because the minimum and maximum of the clamp are both 400. `sync.checkpoint_verify_concurrency_limit` (default 1,000) therefore has no effect on native applies.
3. BPv1's decoded-block pool counts blocks and has no byte bound. Its count is `max(110,110, 128) + 2 × bpv1.max_concurrent_blocks`, which is 110,118 by default, because chain state may retain `(10 forks + 100 invalidated blocks) × 1,001` blocks. A code comment assumes about 100 blocks.
4. During fallback draining and legacy fallback, block sync keeps fetching bodies, and the block-sync driver returns each one as a cancelled apply. The bodies are fetched again after the fallback round.
5. The legacy handshake closes the TCP connection on a `Reject` outcome whose reason is not "temporarily unavailable". The upgrade code produces no such outcome, so every Legacy kept outcome keeps the connection.
6. A code comment on the upgrade dial's policy says the ALPN floor keys on the `NodeId`. The code keys on the whole upgrade hint, as section 6.4 requires.
7. The header-sync driver keeps an announcement claim for a header that chain state accepts and then evicts at once. The claim holds a table place until the tip passes it.
8. The block-sync throughput probe (`sync.debug_blocksync_throughput_target_height`) applies bodies without apply operations, so rule 1 of section 4.3 does not hold in that debug mode.

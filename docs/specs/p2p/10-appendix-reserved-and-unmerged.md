# 10 — Planned and unmerged work

Status: not normative. Lists work that is not on `origin/main` at `f4df2a7e43` (`v1.10.1`).
States checked on 2026-12-16.

This document is the only place in the set that describes unshipped protocol changes.
Specifications `00` to `09` describe shipped behavior only.
It lists open PRs and drafts, and issues or plans with a written design, that would change a wire rule, a close rule, a local-policy rule of 00 to 09, or an identifier.
Other open issues live in the issue tracker under the `v2 p2p` label.
Known defects in shipped code belong in the "Implementation notes" appendix of the specification that covers them, not here.

## 1. Allocations claimed by unshipped work

The registry in [00](00-architecture-and-registry.md) is the single list of allocated identifiers.
Each change below takes its identifiers from that registry when it merges.

| Identifier | Claimed by | Conflict |
|---|---|---|
| Service ID `zakura.spentness.v1` | Spentness hints (capability bit 6 and stream kind 8, reserved in [00](00-architecture-and-registry.md)) | None. The registry reserves no service IDs. |
| ALPN `zakura-wallet/1` | Wallet transaction submission (capability bit 7 and stream kind 7, reserved in [00](00-architecture-and-registry.md)) | None. The registry allocates only `p2p-v2/N` ALPNs. |
| Capability bit 14, stream kinds 9 and 10 at version 2, service ID `txrelay2` | Transaction relay v2 (draft PR #2754) | Reachability also planned bit 14. |
| Capability bit 14, stream kind 13, ALPN `p2p-v2-probe/1`, control handshake version 2 | Reachability (issue #2805, plan only) | Transaction relay v2 already uses bit 14 in its draft. One of the two must move. |
| None claimed yet | BPv1 proposer ([07](07-reactor-bpv1.md)) from the gateway output ([08](08-overlay-miner-mesh.md)) (draft PR #2751) | The draft changes `HeaderMeta` and the BPv1 commitment without a new stream version and claims no identifier. Its branch still carries BPv1 stream version 1 on the retired capability bit `1 << 12`. It needs a new stream version and capability bit before it merges. |

## 2. Planned work

Each entry gives the change, its state, and the protocol identifiers it would add or change.
Each entry uses the terms of the specification it changes: [03](03-reactor-discovery.md) for discovery, [06](06-reactor-tx-relay.md) for `Have` and the state stream, [07](07-reactor-bpv1.md) for `HeaderMeta`, the BPv1 commitment and the proposer, and [08](08-overlay-miner-mesh.md) for gateway outputs, gateways and standings.

### 2.1 Transaction relay v2: `Have` credit

- State: draft PR #2754, open (branch `adam/tx-relay-pending-age-out-edd28e`). It addresses issue #2736.
- Problem: in v1, a session whose pending set holds 256 or more ids admits a new announcement only while the node-wide pending count is below 64,000, or below 128,000 when no session holds the id pending ([06](06-reactor-tx-relay.md)). A peer that announces ids it never serves can raise the count past those limits, so the sessions of conformant peers drop real announcements.
- Change:
  - Each session starts with 1,024 entries of `Have` credit in each direction, without a message. Each announced entry spends one entry of credit.
  - The receiver returns credit with a new `HaveCredit` message: type 6 on the state stream (kind 10), payload one `u32le` of at least 1. It grants all free entries once at least 128 are free, at most once per 250 ms.
  - The sender accepts a grant of at least 128 entries that keeps its credit at or below 1,024. Any other grant closes the connection with a new close row. A `Have` beyond the sender's credit closes the connection with a second new close row.
  - The node-wide pending count no longer limits admission.
- Protocol identifiers: both streams move to version 2; capability bit 14 replaces bit 11; service ID `txrelay2` replaces `tx-relay`.
- Compatibility: a node with this change and a node at `v1.10.1` share no transaction-relay capability bit. They open no transaction-relay session and relay no transactions to each other over v2. Since `v1.9.0`, a released node that runs the v2 stack with the core pool runs transaction relay v1 by default. With default settings, that covers every node on Testnet and Regtest and no node on Mainnet, where `network.p2p_stack` resolves to `legacy` ([00](00-architecture-and-registry.md)). The draft names legacy gossip over v2 as the fallback between the two versions, but `main` has retired legacy gossip over v2 (capability bit 0, [00](00-architecture-and-registry.md)).

### 2.2 Reachability

- State: issue #2805, open. Implementation plan in Outline ("Reachability: learn and verify a node's own address"), no code.
- Problem: a node on a wildcard listener without a configured external address signs no address into its node record, so no peer can learn how to reach it.
- Change:
  - Control handshake version 2 appends to `Ack` the address from which the responder sees the initiator. A node still accepts version 1.
  - A node takes an address as a candidate own address when it has the bound socket's port, at least two admission hosts report it, and a strict majority of reporting hosts agree.
  - A new probe service on stream kind 13 lets the node ask a peer to dial the candidate own address from a fresh port. The probe dial uses the new ALPN `p2p-v2-probe/1` and runs no control handshake.
  - When probe dials arrive from two distinct admission hosts, the node signs the address into its node record with a 2 h expiry. It renews the proof 90 minutes after each verification, by probes or by inbound connections from two new admission hosts.
- Protocol identifiers: stream kind 13 and a new capability bit (see §1), control handshake version 2, ALPN `p2p-v2-probe/1`.

### 2.3 One memory budget for the v2 stack

- State: PR #2713, open (branch `memory-budget`), with follow-ups in issue #2764.
- Change: replaces `peer_memory_budget_bytes` and the worst-case per-connection windows ([02](02-handshake-sessions-and-regulation.md)) with one node-wide memory budget, configured under `[memory]`. The budget funds all memory of the v2 stack. Each consumer leases bytes from the budget before it uses them and returns them when it is done. Receive credit follows the node's own requests, and send windows grow toward twice the congestion window. No wire change.

### 2.4 Wallet transaction submission

- State: draft specification in the repository ([wallet-transaction-submission.md](wallet-transaction-submission.md), version 0.2). No production code.
- Change: wallets connect over a separate ALPN, `zakura-wallet/1`, and submit transactions on request-response streams of kind 7 under capability bit 7, outside the peer connection limits.
- Open question in the draft: admission reads the ALPN list from the client's first Initial packet. A ClientHello with the `X25519MLKEM1024` key share spans two Initial packets ([01](01-quic-transport-and-identity.md)), and the TLS library orders extensions at random, so the ALPN list is in the first packet only on some connections.

### 2.5 Spentness hints

- State: branches `feat/spentness-hints` (draft PR #961) and `feat/spentness-writer` (draft PR #962, stacked on it), both closed without merging. #961 builds, distributes and caches artifacts. #962 adds the opt-in state construction that uses them. Both branches predate the removal of legacy gossip over v2 and need a rebase.
- Change: spentness hints let checkpoint sync skip transparent outputs that are spent by its last checkpoint. A spentness artifact is a release-reviewed bitmap with one bit per transparent output up to that checkpoint. A set bit means that the output is still unspent there. The node binary carries a release-reviewed descriptor of each accepted artifact, including its SHA-256 hash. The service is a request-response service on stream kind 8 under capability bit 6 that serves byte ranges of verified artifacts.

### 2.6 Native genesis fetch

- State: PR #2827 closed without merging. Bundled genesis blocks replaced it ([09](09-node-integration-and-dual-stack.md)). No open issue or PR plans a native fetch.
- Remaining gap: on a network with a custom genesis block, a node without the legacy stack obtains block 0 only through `submitblock`.

### 2.7 BPv1 changes in review

- State: PRs #2889, #2890, #2891, #2892, #2893 and #2894 are open; several target `feat/b8-up-*` branches rather than `main`. #2893 also merges PR #2888, which changes only local QUIC behavior: send buffering, socket handling and the path loss counters that #2893 reads. Draft PR #2751 and issue #2746 propose taking the BPv1 proposer from the gateway output ([08](08-overlay-miner-mesh.md)).
- Change: #2889 runs the BPv1 commitment check and part-proof checks on a blocking thread pool, not on the async runtime's workers, and makes the first repair round wait at least 250 ms. #2890 assembles blocks without copying the body. #2891 publishes over BPv1 a block that a miner submits for the node's own template, before chain state admits it. It also keeps 16 prepared encodings instead of 4, and encodes a solved block's body again when its coinbase carries one of the last 1,024 BPv1 commitments that the proposer issued and no prepared encoding remains for it ([07](07-reactor-bpv1.md), sections "Proposer duties" and "Buffers and concurrency"). #2892 writes each pushed part directly behind its own one-index push-flagged `Have`, queues 16 data-stream frames instead of 2, and sets lower bounds on the late timers. #2893 gives each stripe its own repair clock and ranks pull suppliers by path loss and late deadlines, both always on. It also adds three choices, all off by default: a `spread` holder policy, pulls of the last source parts from nearby peers before repair, and pulls whose next `Want` overlaps the previous part's proof check. #2894 turns those three on and raises `decode_concurrency` from 2 to 4. No PR adds a message, a stream version or an allocation.
- #2751 adds a flags byte after `part_root` in `HeaderMeta`. When the coinbase carries exactly one gateway output, `HeaderMeta` omits the 32-byte proposer `NodeId`, the BPv1 commitment leaves it out, and every node whose `NodeId` starts with the gateway ID may push seed parts. The draft does not change the stream version, because BPv1 was opt-in when it was written. Its branch still carries BPv1 stream version 1 on the retired capability bit `1 << 12`. BPv1 now runs by default. If the change landed on `main` under stream version 2, a shipped node and a node with the draft could not decode each other's `HeaderMeta`. Each would close the connection with a fault close ([07](07-reactor-bpv1.md)), which ends every service with that peer. The draft therefore needs a new stream version and capability bit (§1).

### 2.8 Dual-stack upgrade decided by the initiator

- State: issue #2870, open.
- Change: replace the handoff deadline of the legacy TCP upgrade ([09](09-node-integration-and-dual-stack.md)) with an explicit decision by the upgrade initiator.

### 2.9 Shared tombstones and peer cooldowns

- State: issue #1439, open.
- Change: one mechanism, shared by all services, that remembers ended exchanges (so in-flight messages do not cause a fault close) and keeps cooldowns for peers that were unproductive or misbehaved. Today the regulation layer keeps tombstones only for subscriptions ([02](02-handshake-sessions-and-regulation.md)), BPv1 keeps its own retired-block records ([07](07-reactor-bpv1.md)), and each service keeps its own cooldowns. The QUIC admission hook already has a ban check that nothing feeds ([01](01-quic-transport-and-identity.md)).

### 2.10 Miner Mesh view for every reactor

- State: issue #2694, open.
- Change: the node publishes one Miner Mesh view (rank, block count, standing and set membership per node) that every reactor reads, so transaction relay, block propagation, block sync and BPv1 can prefer gateways ([08](08-overlay-miner-mesh.md)). It changes local policy only.

### 2.11 Miner Mesh research proposals

- State: under evaluation in the Outline Miner Mesh plan ("Phase 2. Gateway delegation, privileged admission and block push") and in research notes. No issue, no branch, no code.
- Ideas:
  - a mining pool key, committed in the coinbase, that signs gateway delegation certificates valid for at most one day of blocks, carried in a signed node-record extension;
  - deeper or pre-TLS reserved inbound capacity for miners beyond the 10 funded preferred places already shipped in Phase 1 (overlapping #2796 in §2.14);
  - direct native push of a miner's own block between gateways;
  - private fanout of BPv1 parts among miners.
- Each idea would change the gateway output, the node record or the messages, so each would need new allocations under §1.

### 2.12 Transaction relay stall park

- State: PR #2887, open, based on `main`.
- Change: a stall no longer closes the connection. Each stall ends the transaction-relay session and parks the peer. A stall that starts less than 180 s (one park, [06](06-reactor-tx-relay.md)) after the previous park ended doubles that park, up to eight times 180 s. The node keeps the park history across the peer's sessions, which removes the session-scoped stall record that [06](06-reactor-tx-relay.md) records as a departure. No message or identifier changes.
- Also in #2887: each admitted connection's whole QUIC receive window counts against the peer memory budget ([02](02-handshake-sessions-and-regulation.md)). The BPv1 data stream's receive share and output share become the larger of 8 MiB and one largest `HeaderMeta` plus 64 largest `Part` frames ([07](07-reactor-bpv1.md)). At the shipped block size limit both stay 8 MiB.

### 2.13 Repeated gateway outputs and the template's gateway script

- State: draft PR #2769, open, based on `main`.
- Change: a coinbase whose gateway outputs all carry one gateway ID names that gateway. Gateway outputs with two different gateway IDs still name none. This changes rule 4 of "Reading a coinbase" in [08](08-overlay-miner-mesh.md). `getblocktemplate` gains the field `minermeshscriptpubkey`: the gateway output's lock script, present while the node announces a gateway. No message or identifier changes.

### 2.14 Inbound TLS handshakes for empty preferred places

- State: draft PR #2796, open, based on `main`. It addresses issue #2794.
- Change: while ordinary inbound places are full, the node admits a caller before TLS only while fewer inbound connections are in their TLS handshake than it has empty preferred places. Each empty place then admits one caller at a time. This changes "Inbound admission" in [08](08-overlay-miner-mesh.md). Local policy only.

### 2.15 Legacy fallback at genesis

- State: draft PR #2797, open, based on `main`.
- Change: the fallback watchdog of [09](09-node-integration-and-dual-stack.md) probes legacy peers only when the verified tip is above genesis and the best header is at most 2 blocks above the verified tip. At genesis, or while either height is unknown, a `dual` node waits the full tip-stall time of [09](09-node-integration-and-dual-stack.md) (60 polls) before a fallback round. This changes rule 3 of "Fallback to legacy chain sync" in [09](09-node-integration-and-dual-stack.md). Local policy only.

### 2.16 Block-sync bodies for withdrawn requests

- State: draft PRs #2425 and #2589, open, based on `main`.
- Change: a body that answers a request that the session withdrew counts as block progress for the peer when its height is at or below the download floor ([05](05-reactor-block-sync.md)) (#2425). A body whose request a sequencer reset ([05](05-reactor-block-sync.md)) withdrew is adopted, not ignored (#2589). Both change how block sync treats late bodies ([05](05-reactor-block-sync.md)). Local policy only.

### 2.17 Block-sync successor (request IDs and hash-addressed bodies)

- State: planned successor concept (formerly noted in the retired peer-message-regulation draft); no wire specification, issue, or code yet.
- Change: identify each block request with a receiver-chosen nonzero request ID and address requested bodies by header hash rather than height ranges, with every body and terminal echoing the request ID. That removes the regulated height-range overlap restriction of stream 6 version 3 ([05](05-reactor-block-sync.md)) and binds every body directly to the requester's selected chain. Requires a new stream version and capability bit when specified.

## 3. Out of scope

Beta-blocker status, property-testing debt and audit follow-ups change weekly and do not describe protocol. They live in the issue tracker.

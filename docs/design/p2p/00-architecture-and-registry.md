# 00 — The v2 stack: design overview

Zakura's v2 stack replaces Bitcoin-derived TCP gossip with authenticated QUIC connections carrying independent framed services.
Each node proves a post-quantum identity, negotiates the services both sides run, and isolates each service on its own streams.
The goal is bounded memory, CPU, and bandwidth under adversarial peers while delivering near-tip blocks ahead of bulk sync.
The normative registry and stack-wide rules are in [specs/00](../../specs/p2p/00-architecture-and-registry.md).

## Goals and constraints

- Authenticate every peer with a hybrid post-quantum identity that can add keys without changing its existing `NodeId`.
- Bound every resource without banning identities, because creating a new `NodeId` costs nothing.
- Isolate service failures and stalls so one service does not take down unrelated services on the same connection.
- Prioritize near-tip block delivery over header sync, bulk block sync, and transaction relay on shared links.
- Keep each service small enough to specify, simulate, and fuzz independently as a deterministic state machine separated from I/O.

## How it works

Every native connection has three layers: TLS authentication, a one-shot control handshake on stream `0`, and independent service sessions carrying length-framed messages.

```mermaid
sequenceDiagram
    participant I as Initiator
    participant R as Responder
    I->>R: QUIC + post-quantum TLS 1.3 (ALPN p2p-v2/5)
    Note over I,R: Both NodeIds authenticated
    I->>R: Control stream: Hello (capabilities, limits)
    R->>I: Control stream: Ack (intersection, agreed limits)
    I->>R: Stream prelude "ZKST" kind 4 (discovery)
    I->>R: Stream prelude "ZKST" kind 5 (header sync)
    Note over I,R: Either side opens block sync (6) and BPv1 (11, 12)
    Note over I,R: One session per negotiated service; 8-byte framed messages
```

Each service owns one 64-bit capability bit.
The initiator offers the bits for every service it runs now; the responder accepts the intersection.
Each service declares an open mode (`initiator only` or `either side`) and one or two stream kinds.
Every non-control stream opens with a prelude naming its stream kind, version, and frame cap, followed by frames with an 8-byte header (`type`, `flags`, `payload_len`).

## Services and overlays

| Component | Role | Main messages / signals |
|---|---|---|
| [Discovery](03-reactor-discovery.md) | Learns peer records and service summaries; drives outbound dialing | `Hello`, `GetPeers`/`Peers`, `GetServices`/`Services` |
| [Header sync](04-reactor-header-sync.md) | Syncs header chains and note-commitment tree records via credit subscriptions | `Status`, `SubscribeHeaders`, `Headers`, `HeadersOutcome` |
| [Block sync](05-reactor-block-sync.md) | Downloads and serves verified block bodies in parallel | `Status`, `GetBlocks`, `Block`, `BlocksDone`, `RangeUnavailable` |
| [Transaction relay](06-reactor-tx-relay.md) | Relays unmined transactions across core mempools | `Hello`, `Have`, `GetTxs`, `Tx`, `NotFound` |
| [BPv1](07-reactor-bpv1.md) | Propagates near-tip blocks as erasure-coded parts | `HeaderMeta`, `Have`, `Part`, `Want`, `WantEnd`, `StripeDone`, `BlockDone` |

[Miner Mesh](08-overlay-miner-mesh.md) is an overlay rather than a wire service: mining nodes read optional coinbase gateway outputs from the best chain and reserve connection places above the ordinary limit for top gateways.
[Node integration](09-node-integration-and-dual-stack.md) coordinates single-owner block application, near-tip body claims, and dual-stack TCP-to-QUIC upgrades.

## Notable design choices

### Resource bounds replace identity bans

Because a peer can generate unlimited `NodeId`s for free, banning identities bounds nothing.
Every limit keys on consumable resources instead: admission-host counts, handshake slots, QUIC flow-control windows, receive shares, and request caps.
A single peer memory budget (`16 GiB` by default) sizes the connection count so every admitted peer receives full-size windows rather than shrunken ones.

### Pre-allocation frame checks

Every stream kind declares a static table of message types with payload bounds and one regulation role (`announcement`, `metered`, `request`, `subscription`, or `response`).
The reader validates the 8-byte header against that table and against live reservations or credit before allocating payload memory, so unsolicited or oversized frames fail at zero payload allocation.

### Fault closes vs. neutral closes

Every connection close is either a **fault close** (naming one provable wire-violation row) or a **neutral close** (blaming nobody).
A conformant peer never triggers a fault close: timeouts, stalls, capacity limits, duplicate connections, and local panics always close neutrally.

### Rate state survives session reopens

A session can end and reopen on the same connection while other services continue.
Connection limits, cadence buckets, byte buckets, reopen counts, and stall records survive the restart, so opening a fresh stream cannot replenish a peer's allowance.
Three shipped services depart partially from this rule at `v1.10.1` — transaction relay, block sync, and BPv1 keep part of their stall or late-traffic state in the session ([specs/00](../../specs/p2p/00-architecture-and-registry.md), section "State scope").
All other session state is released when the session ends.

### Stall containment and local send priority

By default, a first stall retires only that session and parks that service with the peer; a repeated stall closes the connection neutrally.
BPv1 differs by pausing outgoing pulls in-session for `30 s` on a first liveness stall and closing immediately if a control write stalls.
Across competing streams on one connection, local send priority orders BPv1 control (`30`), BPv1 data (`20`), header sync (`10`), and everything else (`0`), while shared body claims keep block sync and header sync off near-tip blocks BPv1 is delivering.

## Limits and failure handling

- Pre-TLS admission bounds connections and handshakes per admission host and node-wide before post-quantum cryptography runs.
- Each service declares per-connection receive and output shares; startup rejects budgets that fund too few connections or overflow node accounting.
- Local failures (full budgets, storage errors, task panics) close neutrally and never fault the peer.

## Related documents

- [specs/00](../../specs/p2p/00-architecture-and-registry.md): master glossary, identifier registries, 26-message index, and stack rules.
- [01 QUIC transport and identity](01-quic-transport-and-identity.md): transport, TLS 1.3, and `NodeId` proofs.
- [02 Handshake, sessions and regulation](02-handshake-sessions-and-regulation.md): framing, session lifecycle, regulation roles, and memory budget.
- [specs/10](../../specs/p2p/10-appendix-reserved-and-unmerged.md): planned and unmerged protocol extensions.

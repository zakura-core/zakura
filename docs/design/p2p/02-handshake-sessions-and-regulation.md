# 02 — Handshake, sessions and regulation: design overview

This layer turns an authenticated QUIC connection into bounded, multiplexed service sessions.
Its primary constraint is pre-funded resource accounting: no peer may force memory, CPU, or bandwidth beyond what the node budgeted at startup.
Its second constraint is blast-radius isolation: stalls and protocol violations stay scoped to their session or connection and never blame a conformant peer.
Normative rules are in [specs/02](../../specs/p2p/02-handshake-sessions-and-regulation.md).

## Goals and constraints

- Agree on capabilities, limits, network, and chain once per connection before any service stream opens.
- Enforce message types, payload bounds, reservations, and credit on the 8-byte frame header before allocating payload buffers.
- Size admitted connections from one node-wide peer memory budget instead of shrinking flow-control windows.
- Keep admission keyed on network addresses (`/64` IPv6 or IPv4), never on free `NodeId`s.
- Support opportunistic legacy TCP-to-QUIC upgrade (`p2pv2up`) without risking working TCP links.

## How it works

A connection progresses through three phases:

1. **Control handshake (stream `0`).** The initiator writes one length-prefixed `Hello` (protocol, network, chain ID, `NodeId`, capabilities, limits); the responder validates it and replies with `Ack` (accepted capability intersection and clamped limits). Both sides register the connection and tie-break duplicates by keeping the connection whose initiator has the smaller `NodeId`.
2. **Service sessions.** For each agreed service, the designated opener (`initiator only`, or the smaller-`NodeId` collision winner for `either side`) opens the service's streams, writing a `"ZKST"` stream prelude (plus a shared random `wire_id` for two-stream layouts). Ending any member ends the session; the opener may reopen after exponential backoff (`250 ms` to `8 s`).
3. **Regulated frames.** Every service message travels as an 8-byte header (`type`, `flags = 0`, `payload_len`) plus payload, validated against the stream kind's declarative message table before allocation.

```mermaid
sequenceDiagram
    participant I as Initiator
    participant R as Responder
    I->>R: QUIC + TLS (01)
    I->>R: Control stream: Hello
    R->>I: Control stream: Ack
    Note over I,R: Register connection; resolve duplicate by lower initiator NodeId
    I->>R: Open session stream(s): "ZKST" prelude [+ wire_id]
    loop Framed traffic
        I->>R: 8-byte header -> header check -> allocate & read payload
        R->>I: Frames
    end
```

On dual-stack nodes, mutually capable legacy TCP peers also exchange `p2pv2up` messages during the TCP handshake; the TCP initiator dials QUIC using the native control handshake (zero legacy transcript), and both sides close TCP only once the native connection registers ([09](09-node-integration-and-dual-stack.md)).

## Main messages

| Message | Carrier | Direction | Purpose |
|---|---|---|---|
| `Hello` | Control stream `0` | Initiator → responder | Offers capabilities and limits; binds network, chain, and identity |
| `Ack` | Control stream `0` | Responder → initiator | Fixes negotiated capabilities and clamped limits |
| Stream prelude (`"ZKST"`) | Every service stream | Opener → acceptor | Declares stream kind, version, inbound frame cap, and optional `wire_id` |
| `p2pv2up` `Init`/`Accept`/`Reject` | Legacy TCP | Between dual-stack peers | Exchanges `NodeId` and address hints for native QUIC dial |

## Notable design choices

### Declarative roles enable zero-allocation header checks

Every row in a stream's message table carries one role: `announcement` (cadence), `metered` (byte rate), `request` (in-flight cap), `subscription` (object + byte credit), or `response` (matches a live reservation or subscription).
The reader validates type, flags, length, and response/credit eligibility from the 8-byte header before reserving memory or reading the payload, capping malformed-frame cost to 8 bytes.

### Connection-scoped abuse state and collision determinism

Cadence buckets, byte buckets, and reopen counters live on the connection, not the session, so stream churn never mints fresh bursts.
For either-side services, both peers compute the same collision winner from their `NodeId`s, so both can predict the outcome if offers cross.

### Tolerance margins prevent false faults on slow links

- An empty cadence bucket never closes a connection: all-paced streams pause reading and let QUIC flow control backpressure the sender.
- Metered byte buckets include the stream receive window and a `+12.5%` refill margin so only genuine overruns close (`CONN_CLOSE_18`).
- Responders allow `2×` the advertised in-flight request or subscription limit before faulting, absorbing endings in transit.

### Per-service stall isolation

By default, a service's first stall retires only its session and parks that service for a cooldown while sibling services continue; a second stall on the connection closes neutrally (`StallPolicy`).
Transaction relay, block sync, and BPv1 replace this default with service-specific escalation ([specs/02](../../specs/p2p/02-handshake-sessions-and-regulation.md), section "Stalls").
A 10 s write timeout, a mid-frame read timeout, or a peer stream reset ends its own session, and services may count those failures toward stalls.

### Fixed-window memory budgeting and host-keyed admission

Every admitted connection reserves full initial QUIC windows (`64 MiB`) plus enabled stream receive shares (`~136 MB` total at defaults).
Subtracting socket queues (`256 MiB`/socket) and pending handshake windows from the `16 GiB` peer memory budget yields the funded connection count (`108` Mainnet / `107` Regtest, funding `92` ordinary slots plus `10` Miner Mesh preferred places) without shrinking per-peer windows.
Pre-TLS admission keys on admission host (IPv4 or IPv6 `/64`), routing unvalidated over-limit callers through QUIC `Retry` on a separate cadence ledger so spoofed packets cannot drain a real host's allowance, while keeping a `1/4` outbound reserve on connections and handshakes.

## Limits and failure handling

- **Memory & CPU:** Peer memory budget caps connections; stream receive shares bound queued frames; stream opens rate-limit at `32/s`; inbound stream setup serializes one stream at a time with `3 s` per-read prelude timeouts.
- **Fault vs. neutral:** Provable wire violations reset the stream and close neutrally on the wire (close codes carry no blame); idle timeouts (`150 s`), duplicates, capability changes, overload, and repeated stalls close neutrally.

## Related documents

- [specs/02](../../specs/p2p/02-handshake-sessions-and-regulation.md): wire layouts, check orders, regulation math, and `CONN_CLOSE_*` / `REG_CLOSE_*` rows.
- [00 Architecture and registry](00-architecture-and-registry.md): glossary and identifier registries.
- [01 QUIC transport and identity](01-quic-transport-and-identity.md): TLS, `NodeId`, and QUIC Retry.
- [03](03-reactor-discovery.md)–[07](07-reactor-bpv1.md): service streams, tables, and stalls.
- [08 Miner Mesh](08-overlay-miner-mesh.md) and [09 Node integration](09-node-integration-and-dual-stack.md): preferred places and `p2pv2up` handoff timing.

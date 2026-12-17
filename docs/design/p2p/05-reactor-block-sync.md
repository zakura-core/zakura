# 05 — Block sync: design overview

Block sync downloads block bodies for headers already in the header chain, orders them into contiguous runs for verification, and serves verified bodies to peers.
Its goal is saturating available peer bandwidth from genesis to tip under strict look-ahead memory bounds, without blaming slow or forked conformant peers.
Normative rules are in [specs/05](../../specs/p2p/05-reactor-block-sync.md).

## Goals and constraints

- Pull bodies from many peers in parallel to keep the block verifier saturated.
- Bound serialized and decoded look-ahead memory regardless of how far headers run ahead of verified bodies.
- Prevent head-of-line stalls at the lowest missing height without wasting bandwidth on speculative duplicates.
- Reject tampered or invalid bodies immediately while treating slow peers and alternate branches neutrally.
- Yield near the chain tip to BPv1 and act as its automatic fallback when propagation fails.

## How it works

Either side (collision winner proactively) opens persistent stream kind `6`, which carries symmetric requester and responder roles.
Each end advertises its servable height range and request limits in `Status`.
Every session runs an autonomous **peer routine** that pulls heights from a shared work queue, sends `GetBlocks` (`count = 1`), validates responses, and forwards bodies to a single **sequencer** task that advances the **download floor** (highest height with every block up to it received).

```mermaid
sequenceDiagram
    participant R as Peer routine (requester)
    participant P as Peer (responder)
    P->>R: Status (servable range, max_inflight, limits)
    R->>P: GetBlocks(start = h, count = 1)
    P->>R: Block (serialized block at h)
    P->>R: BlocksDone(start = h, count = 1)
    Note over R: Header hash check -> full decode -> coinbase height + Merkle root
    R->>R: Hand body to sequencer (advance floor -> verifier)
```

## Main messages

| Message | Stream | Direction | Purpose |
|---|---|---|---|
| `Status` | 6 | Both | Advertises servable height range, tip hash, and request limits |
| `GetBlocks` | 6 | Requester → responder | Requests a contiguous range of `1..=128` heights (Zakura requests `1`) |
| `Block` | 6 | Responder → requester | One consensus-serialized block body (`1..=2,000,000 B`) |
| `BlocksDone` | 6 | Responder → requester | Ends an exchange that sent `>= 1` body, reporting the count sent |
| `RangeUnavailable` | 6 | Responder → requester | Ends an exchange with `0` bodies, echoing the requested count |

## Notable design choices

### Single-block requests with decentralized peer routines

Although the wire format supports `1..=128` blocks per request, Zakura always requests and serves `1` block.
A multi-block request pins several heights—potentially including the floor—behind one slow peer, whereas a 9-byte single-block request yields one RTT/bandwidth sample per body and allows fine-grained scheduling with no central bottleneck.

### Byte-based BBR-like request window with reliability scaling

Block sizes span bytes to `2 MB`, so each peer routine sizes its in-flight window in bytes rather than requests: `3 × BDP` (`RTprop × BtlBw` over 10 s windows), clamped to `2,524,288 B ..= 32 MiB`, bounded by a delay-gradient ceiling and periodic `200 ms` probe-RTT phases.
An EWMA reliability score scales the window down to `0` for peers that drop or time out requests, while slow peers that reliably deliver keep a small working window.

### Floor rescue without proactive hedging

Suppose the node holds blocks `101` through `110` but still needs block `100`: further downloads past `110` consume memory without advancing verification.
Rather than hedging proactively across multiple peers, block sync gives the floor height four advantages: the lowest-`RTprop` peer takes it first; floor requests may exceed the peer's window by `2` bypass slots; measured peers get a `2 s` floor deadline instead of `8 s`; and expiring that deadline revokes the height for another peer (while keeping the original wire reservation alive so late arrival never causes a fault).

### Two-stage header-first decode and shallow raw queue

On arrival, a routine decodes only the block header (~`1.5 KB`) first.
A header hash that matches no expected range retires only the session without fault, so peers on another branch are never penalized.
Only matching headers decode transactions and check coinbase height plus transaction Merkle root before entering shared memory; failures close with a fault.
An 8-frame inbound queue bounds raw undecoded bytes (~`20 MB`/session) without complex byte-budgeted raw buffers.

### Bounded decoded memory and commit-window immunity

Decoded blocks take ~`4×` their wire size, so the sequencer keeps decoded copies only at the floor and inside the `512 MiB` post-checkpoint submission window, retaining other buffered blocks serialized.
Above the `401`-height **commit window** (always requestable so checkpoint ranges finish), requests pause at `1.5 GiB` estimated look-ahead or `262,144` bodies.
Near the tip, block sync checks shared body claims at queue fill, work take, and write start so it skips blocks BPv1 owns and immediately fetches them if BPv1 releases ([09](09-node-integration-and-dual-stack.md)).

## Limits and failure handling

- **Faults:** Malformed frames, overlapping requests, unsolicited responses, bad coinbase height/Merkle root, or post-verification tampering close with `BSYNC_CLOSE_*` / `REG_CLOSE_*`.
- **Budgets:** Global in-flight request budget defaults to `102 × 32 MiB` (`3,264 MiB`); serving bounds to `24` read jobs (`12`/peer), `64 MiB` unsent per peer (`6,528 MiB` node default), and `2,816` advertised in-flight requests per peer (`512 MiB` bookkeeping budget).
- **Stalls:** Missing progress for `32 s` (`request_timeout × 4`, plus up to ~`7.63 s` transfer time and one optional `8 s` outbound-congestion grace), an overdue ending, or a stream reset/timeout with pending work retires the session and parks the peer for `180 s`. A stall in the first readmitted session on the same connection closes neutrally (`StallPolicy`).

## Related documents

- [specs/05](../../specs/p2p/05-reactor-block-sync.md): exact wire layouts, BBR formulas, look-ahead accounting, and close rows.
- [02 Handshake, sessions and regulation](02-handshake-sessions-and-regulation.md): reservations, commitments, and stalls.
- [04 Header sync](04-reactor-header-sync.md) and [07 BPv1](07-reactor-bpv1.md): upstream headers and near-tip handoffs.
- [09 Node integration](09-node-integration-and-dual-stack.md): shared body claims, verifier driver, and legacy fallback.

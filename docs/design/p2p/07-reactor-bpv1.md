# 07 — BPv1 block propagation: design overview

BPv1 delivers newly mined post-NU7 blocks near the chain tip as erasure-coded parts so many peers forward distinct pieces in parallel instead of waiting for whole-block downloads at each hop.
Every part verifies on arrival against a proof-of-work coinbase commitment, letting nodes relay verified parts before reconstructing the full block.
Blocks BPv1 does not finish in time hand off automatically to block sync.
Normative rules and the self-contained Reed–Solomon parity math are in [specs/07](../../specs/p2p/07-reactor-bpv1.md).

## Goals and constraints

- Propagate newly mined blocks across heterogeneous links in sub-second time to reduce orphan rates.
- Split upload load across peers by forwarding erasure-coded parts in parallel before full-block assembly.
- Authenticate every byte on arrival with zero proposer signatures or trusted registries.
- Fault-close only on provable wire or commitment violations; treat slowness and lost races neutrally.
- Coordinate with block sync and header sync via shared body claims so near-tip blocks are neither duplicated nor stuck.

## How it works

At template time, the **proposer** encodes all post-coinbase transactions (`body`) into systematic GF(2^16) Reed–Solomon stripes of `4 KiB`–`64 KiB` source parts (`k <= 64`) plus `ceil(k / 3)` parity parts (`n <= 86`), builds a two-level BLAKE3 Merkle tree over all parts, and writes a commitment hash (covering genesis hash, profile ID, coding, part root, and proposer `NodeId`) into one zero-value coinbase `OP_RETURN` (`"BP" 01 C`).
The miner commits to the parts in the coinbase transaction; the block header commits to that transaction; a receiver checks this link and the header's proof of work before relying on the commitment.

```mermaid
flowchart LR
  P[Proposer] -- "HeaderMeta, flagged Have + pushed Parts (relay)" --> H1[Holder A]
  P -- "HeaderMeta, flagged Have + pushed Parts (relay)" --> H2[Holder B]
  H1 -- "HeaderMeta, flagged Have + pushed Parts" --> N[Node]
  H2 -- "HeaderMeta, flagged Have + pushed Parts" --> N
  N -- "Want (control stream 11)" --> O[Peer with Have]
  O -- "Part ... WantEnd (data stream 12)" --> N
  N -- "reconstruct, re-encode check" --> V[Block verifier]
```

Either side opens a two-stream session: **control stream `11`** (priority `30`: `Want`, `StripeDone`, `BlockDone`) and **data stream `12`** (priority `20`: `HeaderMeta`, `Have`, `Part`, `WantEnd`).
At solve time, the proposer **pushes** each part once to a fast **holder** (plus unpushed cover copies so losing any single peer still leaves every stripe recoverable).
Holders verify each part's BLAKE3 proof and push relay-flagged parts one hop further; all subsequent hops **pull** via `Have`/`Want` in predicted earliest-arrival order (`rtt + queued / bw`).
`WantEnd` travels on the data stream behind its `Part`s so the end cannot overtake the parts it counts.

## Main messages

| Message | Stream | Purpose |
|---|---|---|
| `HeaderMeta` | Data (12) | Block header, coinbase binding paths, coding tuple, part root, proposer `NodeId` |
| `Have` | Data (12) | Announces verified parts (compact list or bitmap); flags authorize pushes and holder relays |
| `Part` | Data (12) | One part with its leaf-to-root BLAKE3 Merkle proof |
| `Want` | Control (11) | Requests missing slots of one stripe (11-byte bitmap) |
| `WantEnd` | Data (12) | Ends one `Want` with queued count and reason (`Served`, `UnknownBlock`, `Retired`) |
| `StripeDone` / `BlockDone` | Control (11) | Stops further sends for one stripe (at `k` parts) or the whole block |

## Notable design choices

### Proof-of-work coinbase commitment replaces proposer signatures

Because proof of work covers the header, the header binds the coinbase (via txid and ZIP 244 auth-data Merkle paths), and the coinbase binds the part root, exactly one valid `HeaderMeta` exists per block with no proposer key registry or conflict resolution.
When decoding from parity, the receiver re-encodes all `n` parts and checks the stripe root, sending inconsistent proposer encodings straight to block-sync fallback instead of the verifier.

### Two-hop bounded push followed by arrival-ordered pull

Unbounded multi-hop push amplifies duplicates on busy relays; pure pull adds a round trip at every hop.
BPv1 pushes only from the proposer (`<= n` parts/stripe) and one hop of holders (`<= n - k` parts/stripe), then switches to greedy pull capped at `max(2 parts, 2 × BDP)` per peer.
Announcements to peers outside the initial ranked fan-out group delay `500 ms` so peers receiving parts elsewhere skip redundant `Have`s.

### Single ordered data queue and zero-copy prefix authorization

Placing `HeaderMeta`, flagged `Have`, `Part`, and `WantEnd` in one cancellable FIFO data queue prevents pushed parts from overtaking authorization and lets `StripeDone`/`BlockDone` purge unsent parts.
On receive, BPv1 inspects the 36-byte `(block_id, index)` prefix and exact frame length against prior authorization (live `Want` or push flag) before decoding proofs or allocating verify work.

### Narrow tip window, monotonic repair, and priority `30`/`20`

BPv1 operates only within `16` heights of `top` and at most `16` above the verified tip, bounding active state to `4` concurrent blocks (`32 MiB` part buffer) and letting the immediate child of the verified tip displace higher blocks when full.
Stalled blocks escalate monotonically: repair rounds unlock `BlockDone` peers and release shared body claims on round `1` so block sync races BPv1, with fixed `15 s` reconstruction and `120 s` verification deadlines guaranteeing fallback.
Local send priorities `30` (control) and `20` (data) place near-tip blocks ahead of every other service.

## Limits and failure handling

- **Faults:** Unauthorized or duplicate parts, bad proofs, bad coinbase commitments, over-limit pushes, and data arriving before `HeaderMeta` close with one of the 16 `Bpv1CloseRow`s.
- **Metadata & late-traffic isolation:** Separate `64`-entry / `8 MiB` admitting and missing-parent pending tables isolate unknown-parent floods (requiring binding, window, and PoW checks before parking); late traffic for retired or dropped blocks consumes bounded allowances rather than faulting peers.
- **Stalls:** Stall state is session-scoped. A first pull-liveness stall pauses outgoing `Want`s in-session for `30 s` and a repeat stall closes neutrally; a stalled control write closes the connection neutrally on its first occurrence.

## Targets, prototype evidence, and related work

The post-Tachyon planning target is `50,000 TPS` at `2 KiB` per aggregated transaction (`819.2 Mbps` / `97.7 MiB/s` of raw body traffic) with `< 500 ms` `t90` propagation (`400 ms` stretch goal: `150 ms` for three ~10,000 km fiber hops and `250 ms` for routing, serialization, queueing, verification, and reconstruction).
In 80-node, 11-region DigitalOcean trials of the earlier `flow` prototype (28-degree random regular overlay), learned multi-hop push suffered queueing amplification at `256 MiB`—forcing the busiest relay to upload ~4× the block body—whereas pull at `1/3` parity received only `1.02–1.05×` the body with no repair (`1.59 s` vs. `2.16 s` `t90`), and striping cut decode `p90` from ~2 s for a single codeword to `115–180 ms`.
Those measurements motivate BPv1's two-hop push plus pull default and striped coding, drawing on erasure-coded seeding like [Rotor](https://www.anza.xyz/blog/alpenglow-a-new-consensus-for-solana), `Have`/`Want` discovery like Celestia's [PBBT](https://github.com/celestiaorg/celestia-app/blob/9c1e04d1dfd090531252f16f34293242d04b1157/specs/src/recovery.md), and per-peer arrival estimation like CometBFT's [DOG](https://github.com/cometbft/cometbft/issues/3263).

## Related documents

- [specs/07](../../specs/p2p/07-reactor-bpv1.md): GF(2^16) parity math, Merkle tree, message rules, and close rows.
- [00 Architecture and registry](00-architecture-and-registry.md): stream priorities and capability bit `1 << 13`.
- [04 Header sync](04-reactor-header-sync.md), [05 Block sync](05-reactor-block-sync.md), and [09 Node integration](09-node-integration-and-dual-stack.md): header admission, shared body claims, and fallback.

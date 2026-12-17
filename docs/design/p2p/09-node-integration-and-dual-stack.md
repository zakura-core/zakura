# 09 — Node integration and dual stack: design overview

Node integration wires the v2 services to chain state, the block verifier, and the mempool, while allowing a node to run legacy TCP beside QUIC with no flag day.
A node in `dual` mode makes two independent decisions: **can this peer switch to QUIC?** and **who can apply blocks right now?**
Normative rules are in [specs/09](../../specs/p2p/09-node-integration-and-dual-stack.md).

## Goals and constraints

- Guarantee single-owner block application so native sync and legacy chain sync never deadlock inside the shared verifier.
- Coordinate BPv1, header sync, and block sync around near-tip blocks so blocks are neither fetched twice nor starved.
- Upgrade mutually capable legacy TCP peers to native QUIC automatically, falling back to TCP without losing connectivity when UDP fails.
- Recover from native sync stalls via legacy fallback leases and resume native sync under a fresh apply epoch.

## How it works

At startup, the node commits its bundled genesis block (Mainnet, Testnet, Regtest), making the header chain ready immediately so header sync enables right away; on a custom chain without genesis committed yet, header sync stays off until genesis commits, then disconnects existing peers once to renegotiate capability bit `10`.
A **sync coordinator** holds the node's single apply phase (`legacy bootstrap`, `native`, `fallback draining`, `legacy fallback`, or `failed`) and a monotonic **apply epoch**.

```mermaid
flowchart LR
    HS[Header sync] -->|admits headers| HC[(Header chain)]
    BP[BPv1] -->|admits header| HC
    BP -->|claims body| BC{{Shared body claims}}
    BC -->|claimed or held: skip| BS[Block sync]
    BP -->|submit| CO{Sync coordinator}
    BS -->|fetched body| DR[Block-sync driver] -->|submit| CO
    CO -->|native phase| VF[Block verifier]
    CO -->|fallback lease| LS[Legacy chain sync] --> VF
    VF --> ST[(Chain state)]
    BP -.->|release on failure| BC
```

In `native`, the block-sync driver and BPv1 submit bodies through the coordinator while legacy chain sync watches progress.
If the verified tip stalls (`10 min` frozen, or legacy peers prove unseen work while the node appears caught up), legacy chain sync requests a fallback lease: the coordinator enters `fallback draining`, cancels queued native applies, wakes waiting submitters to yield, grants `legacy fallback` once zero native applies remain, and returns to `native` at `epoch + 1` after one or two passes (while header sync and block sync keep serving peers throughout).

## Main signals

Node integration defines no v2 wire messages; it coordinates three cross-boundary signals:

| Signal | Boundary | Purpose |
|---|---|---|
| `p2pv2up` `Init`/`Accept`/`Reject` | Legacy TCP peers ([02](02-handshake-sessions-and-regulation.md)) | Exchanges native `NodeId` and address hints during the TCP handshake |
| Shared body claims & grace holds | BPv1, header sync, block sync (in-process) | Prevents duplicate near-tip fetches and triggers immediate block-sync fallback |
| Apply phase & service demand | Sync coordinator and all appliers (in-process) | Enforces single-owner block application and header-sync capability enablement |

## Notable design choices

### Single-owner apply phases and apply epochs

Sharing one block verifier across two independent syncers risks circular waits where a native block waits for a parent only legacy sync can fetch while legacy sync waits for native applies to drain.
Draining native submissions via immediate yield lets legacy sync finish any commit the verifier still holds.
When legacy sync releases control, the coordinator increments the apply epoch so late results from the previous generation are discarded rather than corrupting the new owner.

### Shared body claims and one-shot grace holds

Before BPv1 admits a block's header, it claims the body so block sync skips it.
If header sync or block sync encounters a near-tip block inside the BPv1 window first while a BPv1 peer is live, it records at most one **grace hold** (`<= 1 s`, RTT-scaled) so BPv1's metadata can arrive first.
When BPv1 gives up on a block (as opposed to parking briefly on a missing parent), it records a release that wakes block sync immediately and blocks BPv1 from reclaiming the hash, preventing bad metadata from starving fallback.

### Safe dual-stack upgrade with fallback margin

Dual-stack nodes advertise legacy service bit `24` (`NODE_P2P_V2`).
Peers signal support during the TCP handshake, exchange `p2pv2up` hints after `version`/`verack`, and wait for native QUIC registration (using the native control handshake with zero legacy transcript) before closing TCP.
Handoff expires `200 ms` before the `3 s` TCP handshake deadline so UDP-blocked peers fall back to working TCP.
After upgrade, a `45 s` liveness keeper refreshes the peer's legacy address-book entry so the legacy crawler does not redial and churn the upgraded connection.

### Independent legacy stall watchdog

If an entire native fleet stalls at one height, native peers cannot reveal it.
The watchdog probes legacy peers only when the node appears caught up with a frozen tip, requiring two PoW-valid headers extending the tip or `>= 64` unseen linked headers before taking a fallback lease.
A `zakura`-only node has no legacy peers and logs warnings instead.

## Limits and failure handling

- **Fatal stops:** Exceeding `30 min` in `fallback draining`, failing to persist a consensus-invalid body record (after `3` stale retries), or a block-sync accounting fault stops the node.
- **Upgrade bounds:** Maintained upgrade dials stop after `6` consecutive failures (`1 s..=30 s` backoff); ALPN mismatches pause dials to that `(NodeId, addresses)` hint for `10 min`.
- **Claim bounds & known gap:** Body claims cap marks and release records at `1,024` each, using height watermarks on overflow. Non-cancelled block/header writes log after `30 s` while runtime header reads time out at `30 s`. Known defect at `v1.10.1`: entering `failed` does not stop the node and leaves the block-sync driver spinning until operator restart.

## Related documents

- [specs/09](../../specs/p2p/09-node-integration-and-dual-stack.md): exact startup checks, phase transitions, claim operations, and timeouts.
- [00 Architecture and registry](00-architecture-and-registry.md): `p2p_stack` modes and service enablement.
- [02 Handshake, sessions and regulation](02-handshake-sessions-and-regulation.md): `p2pv2up` wire layouts and capability negotiation.
- [04 Header sync](04-reactor-header-sync.md), [05 Block sync](05-reactor-block-sync.md), [06 Transaction relay](06-reactor-tx-relay.md), and [07 BPv1](07-reactor-bpv1.md): per-service hooks.

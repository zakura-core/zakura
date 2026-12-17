# 06 — Transaction relay: design overview

Transaction relay propagates unmined transactions between native peers running the core mempool.
Peers announce transaction IDs and sizes, fetch missing bodies exclusively from one supplier at a time, and feed admitted transactions onward under fixed memory, bandwidth, and verification bounds.
Normative rules are in [specs/06](../../specs/p2p/06-reactor-tx-relay.md).

## Goals and constraints

- Relay valid transactions quickly while fetching each body from at most one peer at a time.
- Cap announcement and fetch bookkeeping regardless of how many fake or duplicate IDs peers advertise.
- Keep slow or silent peers from blocking other services on the same connection or holding up transaction delivery past a bounded deadline.
- Prevent pool probing: only answer requests for transactions this node announced on the session.
- Separate provable wire violations (immediate fault close) from bad transactions (tip-gated cooldowns and neutral disconnect on repeat).

## How it works

The connection initiator opens two persistent streams together as one session: **data stream `9`** (`Have`, `Tx`) and **state stream `10`** (`Hello`, `GetTxs`, `NotFound`).
Both sides immediately send `Hello` (concurrency limit `serves <= 16` and `max_tx_bytes`), then announce pooled transactions in `Have` batches (up to `1,024` 64-byte `TxId`s + sizes).
For each unknown ID, a node claims it in a node-wide wanted table, obtains a core-pool verification slot, sends `GetTxs`, verifies the returned `Tx` size and `TxId`, and submits it to the pool.

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B
    A->>B: Hello (state stream 10)
    B->>A: Hello (state stream 10)
    B->>A: Have [TxId, size] (data stream 9)
    Note over A: Claim wanted entry; reserve pool slot
    A->>B: GetTxs(TxId) (state stream 10)
    alt B still holds transaction
        B->>A: Tx(TxId, body) (data stream 9)
        Note over A: Verify size + TxId -> submit to core pool
        A->>B: (later) Have for newly admitted transactions
    else B dropped it or too large
        B->>A: NotFound(TxId) (state stream 10)
        Note over A: Mark B tried; retry via next announcing peer
    end
```

## Main messages

| Message | Stream | Direction | Purpose |
|---|---|---|---|
| `Hello` | State (10) | Both (once/session) | Declares max concurrent `GetTxs` served (`1..=16`) and `max_tx_bytes` |
| `Have` | Data (9) | Announcer → peer | Announces `1..=1,024` `(TxId, size)` pairs |
| `GetTxs` | State (10) | Requester → announcer | Requests one transaction body by 64-byte `TxId` |
| `Tx` | Data (9) | Announcer → requester | Delivers one serialized transaction body (`1..=2,000,000 B`) |
| `NotFound` | State (10) | Announcer → requester | Refuses one `GetTxs` (dropped, unannounced, or above `max_tx_bytes`) |

## Notable design choices

### Two streams isolate control from 2 MB uploads

A large transaction can occupy the data stream while requests continue on the state stream; QUIC orders each stream independently, and `TxId` matches replies to requests.
`Have` intentionally shares the data stream with `Tx` so a body always follows the `Have` that announced it and announcements naturally pace behind body reads.

### Connection-scoped byte metering on `Have`

Because `Have` is unsolicited, receivers meter it in payload bytes (`544,000 B` opening allowance — nearly a full `8,000`-tx pool — then `256,000 B/s` steady rate, with `+12.5%` receiver margin and the stream receive window absorbed into bucket depth).
Senders pay before queuing, and the bucket belongs to the connection so session reopens cannot reset the burst.

### Exclusive node-wide fetch claims and adaptive deadlines

Many peers announce the same transaction.
A single node-wide wanted entry lets only one peer claim each ID at a time, and the shared list lets another supplier take over immediately after `NotFound` or a missed deadline without waiting for re-announcement.
Each peer uses an AIMD request window (`5..=16`, local requester cap `10 MB` outstanding) and a size-adjusted deadline (`8 s` plus transfer time at an assumed `100 KB/s`) so slow links are not misclassified as dead.

### Admission thresholds with first-source protection

Each session buffers at most `8,000` pending IDs and remembers `24,000` keyed short-ID hashes in its skip set to avoid re-announcing.
Across the node, pending records admit freely up to `64,000`, protect each session with a `256`-entry reserved share, and admit single-source ("first-source") transactions up to `128,000` — preventing duplicate floods from crowding out a transaction's only supplier.
Excess announcements drop without penalty.

### Staggered parent-before-child fan-out

New transactions announce immediately to a size-scaled group of the fastest peers (`16` for small transactions down to `4` for `2 MB`, with every fourth slot random) and after a `2 s` delay to the remaining peers so peers hearing it elsewhere suppress duplicate `Have`s.
Parents announce before children so receivers avoid unnecessary orphan parking.

## Limits and failure handling

- **Pool backpressure:** Fetching acquires one of `250` relay pool slots before sending `GetTxs`; when full, all sessions pause behind a shared `1 s..=30 s` backoff with single-session probing.
- **Faults vs. cooldowns:** Malformed frames, duplicate `Hello`, `GetTxs` before `Hello`, unsolicited or mismatched `Tx`/`NotFound`, and `Have` byte-rate overruns close as faults (`RELAY_CLOSE_*` / `CONN_CLOSE_18`). Pool-rejected bodies trigger `10 min..=2 h` cooldowns only while the node is synced at tip (and neutral disconnect on repeat or ban), exempting unconditional peers.
- **Stalls:** Give-up timeout, full writer queue, or `10 s` write timeout parks the peer for `180 s` (keeping other services running); a stall in the first readmitted session closes the connection neutrally.

## Related documents

- [specs/06](../../specs/p2p/06-reactor-tx-relay.md): exact wire layouts, metering math, AIMD rules, and close rows.
- [02 Handshake, sessions and regulation](02-handshake-sessions-and-regulation.md): byte-rate buckets, frames, and memory shares.
- [09 Node integration](09-node-integration-and-dual-stack.md): core vs. classic pool activation and tip-gated cooldowns.
- [specs/10](../../specs/p2p/10-appendix-reserved-and-unmerged.md): planned `HaveCredit` (v2) and persistent stall-park changes.

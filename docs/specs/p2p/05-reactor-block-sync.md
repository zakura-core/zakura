# 05 — Block sync reactor specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/05](../../design/p2p/05-reactor-block-sync.md).

## 1. Scope

Block sync downloads the block bodies of heights that the node's header chain already holds.
It hands the bodies to the block verifier in height order and serves its own verified bodies to peers.
It is the bulk path: initial sync, catch-up after downtime, and recovery when BPv1 does not deliver a body.

This document relies on:

- [00](00-architecture-and-registry.md) for the stack-wide terms and the registry: capability bit, stream kind, version, discovery service ID and local send priority.
- [01](01-quic-transport-and-identity.md) for QUIC, TLS and `NodeId`.
- [02](02-handshake-sessions-and-regulation.md) for the wire primitives, the frame, inbound stream setup, sessions (open modes, collisions, session end and reopen, stalls, state that survives a reopen), message regulation (roles, header check, cadence, requests and commitments, responses and reservations), the peer memory budget and the closes.
- [04](04-reactor-header-sync.md) for the header chain. The header chain decides which heights block sync fetches and which hash each height must have.
- [07](07-reactor-bpv1.md) for BPv1, which delivers bodies near the chain tip.
- [09](09-node-integration-and-dual-stack.md) for the shared body claims between BPv1 and block sync, sync ownership, the block-sync driver and the fallback to legacy chain sync. Section 6.7 states only block sync's side of the body claims.

This document does not cover header selection, block verification (the Zcash protocol specification) or how the node applies blocks to chain state.

## 2. Terms

Stack-wide terms are in the glossary of [00](00-architecture-and-registry.md), among them exchange, ending, txid and body anchor. In block sync, an exchange is one `GetBlocks` and every response to it, and its ending is a `BlocksDone` or a `RangeUnavailable`.

| Term | Definition |
|---|---|
| **range** | The heights `start ..= start + count − 1` of one `GetBlocks`. A range is **live** from the moment the requester reserves it until its ending arrives, the session ends, or the request expires before its frame starts to be written. |
| **expected hash** | The block hash that the requester's header chain gives for a height. The requester records the expected hash of every height of a range when it reserves the range. |
| **next expected hash** | For one live range, the expected hash at `start + r`, where `r` is the number of bodies already received for the range. |
| **authorized height** | The height that the requester assigns to a `Block` frame: the height whose expected hash equals the block's header hash. |
| **servable range** | The heights `servable_low ..= servable_high` that a node advertises in its `Status`. |
| **download floor** | The highest height `H` such that the node holds, has submitted or has committed the body of every height up to `H`. It starts at the body anchor. |
| **floor height** | The download floor plus one: the lowest height whose body the node still needs. |
| **floor request** | A request whose start is at or below the floor height. Every other request is an **above-floor request**. |
| **commit window** | The 401 heights above the verified tip. 401 is one maximum checkpoint gap plus one. |
| **look-ahead** | Bodies that the node holds or has requested above the commit window, and their estimated memory. |
| **request round trip** | The time from the moment a peer routine queues a request until the request's last body arrives. |
| **RTprop** | Round-trip propagation time: the smallest request round trip that a peer's requests showed in the last 10 s. |
| **BtlBw** | Bottleneck bandwidth: the largest delivery rate, in body bytes per second, that a peer showed in the last 10 s. |
| **BDP** | Bandwidth-delay product: `BtlBw × RTprop`, in bytes. |
| **request window** | The reserved body bytes at or above which a requester sends no new request to one peer (section 6.2). |
| **reliability** | A per-peer moving average of the fraction of requests that deliver a body. It starts at 1. |
| **floor bypass** | Request room above the request window that only floor requests may use. |
| **retirement clock** | A per-range timer. The requester starts it when it has received every body of the range, or when it stops wanting the range. It bounds the wait for the ending. |
| **no-progress episode** | The time from the first request sent after the last accepted body until the next accepted body. |
| **supplier deferral** | A time during which the node does not ask one peer for one body. |
| **read pause** | Time during which the peer routine does not read the stream because it waits for room in its own pipeline. |
| **sequencer reset** | Block sync's response to a header-chain update in which chain state's tip moves back or to another chain, the chain of headers to the best header stops extending the one that the queued work follows, or chain state's tip grows to a block off that chain while the best header or the body anchor changes. The sequencer moves its download floor and its view of the verified tip to the body anchor and drops its buffered bodies, and each peer routine returns its unreceived requests to the work queue. |

## 3. Streams

| Property | Value |
|---|---|
| Stream kind, version | `6`, version `3` |
| Capability bit | `1 << 8` |
| Stream mode | Persistent. The layout has one stream. |
| Open mode | Either side. The collision winner (the smaller `NodeId`) opens the session; the other end accepts it. When both ends open, the collision rules in [02](02-handshake-sessions-and-regulation.md) section "Collisions and unwanted sessions" decide which session survives. |
| Reopen | Yes, with the backoff in "Session end and reopen" in [02](02-handshake-sessions-and-regulation.md), and only when the demand rules of section 5.1 allow. |
| Frame cap | 3,145,736 B: a 3 MiB (3,145,728 B) payload plus the 8-byte frame header. |
| Inbound queue depth | 8 frames, or the transport's per-stream depth if that is smaller (per-connection limits in [02](02-handshake-sessions-and-regulation.md)). |
| Outbound queue depth | The transport's per-stream depth. Serving has its own byte bound (section 6.6). |
| Frame write timeout | 10 s per frame, as in the per-connection limits of [02](02-handshake-sessions-and-regulation.md). A write timeout ends the session. With outstanding requests it is a stall (section 5.5). |
| Receive share | `326,818 + bbr_max_cwnd_bytes + (floor_bypass_slots + 1) × 3,145,736` B. At the defaults: 43,318,458 B. |
| Output share | `2,000,026 + bbr_max_cwnd_bytes` B. At the defaults: 35,554,458 B. |
| Request limit advertisement | The `max_inflight_requests` field of `Status` (sections 4.1 and 5.4). |
| Stall | Section 5.5. |
| After a stall | Section 5.5. |

The receive share counts:

- 326,818 B from the message table for the responder side: 602 `Status` messages of 53 B (31,906 B) plus 32,768 `GetBlocks` of 9 B (294,912 B);
- the requester's request window cap, `bbr_max_cwnd_bytes` (32 MiB);
- one frame cap for each floor-bypass slot and one for the frame in decode.

The node refuses to start when the receive share exceeds the 256 MiB QUIC stream receive window limit.

Message table:

| Type | Name | Payload bytes | Role |
|---:|---|---|---|
| 1 | `Status` | 53 | announcement; cadence: capacity 602, refill interval 500 ms, send interval 1 s |
| 2 | `GetBlocks` | 9 | request; `max_in_flight` 32,768; no cadence |
| 3 | `Block` | 2 to 2,000,001 | response to type 2; does not end the exchange |
| 4 | `BlocksDone` | 9 | response to type 2; ends the exchange |
| 5 | `RangeUnavailable` | 9 | response to type 2; ends the exchange |

The `GetBlocks` row has no cadence, so the stream has an unpaced row.
A reader therefore records a `Status` beyond the cadence and delivers it (rule 5 of "Cadence" in [02](02-handshake-sessions-and-regulation.md)).

Response cap of a `GetBlocks` reservation (see "Responses and reservations" in [02](02-handshake-sessions-and-regulation.md)):

- frames before the ending: `count`;
- payload bytes, ending included: `min(B, count × 2,000,000) + count + 9`, where `B` is the responder's `max_response_bytes` as the requester last applied it before it sent the request.

The largest response that a node serves at count 1 is 2,000,010 payload bytes in two frames, 2,000,026 B with frame headers.

## 4. Messages

Every payload begins with a one-byte `tag` equal to the frame's `message_type`.
A payload whose first byte differs from the frame's `message_type` → close with `BSYNC_CLOSE_5`.
The header check in [02](02-handshake-sessions-and-regulation.md) runs before every receiver rule below.
It closes with `REG_CLOSE_2`, `REG_CLOSE_3`, `REG_CLOSE_4` or `REG_CLOSE_1` for an unknown type, nonzero flags, a short payload or an oversize frame.

### 4.1 `Status` (type 1, stream 6)

Purpose: tells the peer which bodies this node serves and the limits that the peer's requests must respect.
Role: announcement; cadence: capacity 602, refill interval 500 ms, send interval 1 s.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `tag` | `u8` | `1` |
| 1 | 4 | `servable_low` | `height` | Lowest height of the servable range. |
| 5 | 4 | `servable_high` | `height` | Highest height of the servable range. At least `servable_low`. |
| 9 | 32 | `tip_hash` | `BlockHash` | Hash of the block at `servable_high`. |
| 41 | 4 | `max_blocks_per_response` | `u32le` | `1..=128`. |
| 45 | 4 | `max_inflight_requests` | `u32le` | `1..=32,768`. |
| 49 | 4 | `max_response_bytes` | `u32le` | `1..=33,554,432`. Block bytes per response. |

Sender rules:

1. A node sends `Status` when the session starts and when its servable range or its limits change, with the pacing of section 5.4.
2. `servable_high` is the node's verified tip. While the node's chain state is on a branch that its header chain did not select, `servable_high` is the highest block that both branches share.
3. `servable_low` is `0` on a node that keeps every body. A pruned node sends the lowest height whose body it keeps. When that height is above `servable_high`, the node sends `servable_low = servable_high = 0` and the genesis hash as `tip_hash`.
4. `max_blocks_per_response` is `1`.
5. `max_inflight_requests` is `min(max_inflight_requests from the configuration, the serving limit of section 6.6)`: 2,816 at the defaults.
6. `max_response_bytes` is `max_response_bytes` from the configuration: 33,554,432 at the default.
7. A node serves requests up to the highest `max_inflight_requests` it has advertised on the session (rule 2 of "Requests and commitments" in [02](02-handshake-sessions-and-regulation.md)). From the start of the session, before its first `Status`, the responder enforces the value of rule 5 as its commitment limit. The value is fixed for the node's lifetime, so every `Status` advertises the enforced limit.

Receiver rules (in check order; each names its outcome):

1. A height above 2,147,483,647, `servable_low > servable_high`, or a limit outside its range → close with `BSYNC_CLOSE_6`.
2. The receiver applies the three limits at once to the requests it sends after this point.
3. The receiver applies the servable range under the pacing of section 5.4. A `Status` that arrives faster is held, and a newer one replaces it. Neither is a fault.
4. The receiver ignores `tip_hash`.

### 4.2 `GetBlocks` (type 2, stream 6)

Purpose: asks the peer for the bodies of one range.
Role: request; `max_in_flight` 32,768; no cadence.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `tag` | `u8` | `2` |
| 1 | 4 | `start` | `height` | First height of the range. |
| 5 | 4 | `count` | `u32le` | `1..=128`. `start + count − 1` is at most 2,147,483,647. |

Sender rules:

1. A requester MUST NOT send `GetBlocks` before it has received the peer's `Status`. Reason: the `Status` carries the limits that the requester must respect. The responder does not check this order.
2. A requester MUST keep at most the peer's advertised `max_inflight_requests` exchanges open, as "Requests and commitments" in [02](02-handshake-sessions-and-regulation.md) requires.
3. A requester MUST NOT send a range that overlaps the range of an exchange whose ending it has not received.
4. A requester creates the reservation with the response cap of section 3 and records the expected hash of every height before it sends the request.
5. A requester SHOULD request only heights in the peer's servable range, and SHOULD set `count` to at most the peer's `max_blocks_per_response`. A Zakura requester always sends `count = 1`.

Receiver rules (in check order; each names its outcome):

1. A height above 2,147,483,647, `count` outside `1..=128`, or `start + count − 1` above 2,147,483,647 → close with `BSYNC_CLOSE_7`.
2. The requested range overlaps the range of an exchange whose ending the responder has not yet queued → close with `BSYNC_CLOSE_9`. The check uses the requested range, before section 5.2 shortens it.
3. More open commitments than twice the advertised limit → close with `REG_CLOSE_5`. Between the limit and twice the limit, the responder serves the request and records it.
4. Otherwise the responder serves the exchange as section 5.2 describes.

Example (one block at height `100`; complete frame with 8-byte header): `0200000009000000026400000001000000`.

### 4.3 `Block` (type 3, stream 6)

Purpose: carries one block body of an exchange.
Role: response to type 2; does not end the exchange.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `tag` | `u8` | `3` |
| 1 | var | `block` | bytes | One block in Zcash consensus serialization (header, then transactions): 1 to 2,000,000 bytes. No byte follows the block. |

Sender rules:

1. A responder sends the bodies of one exchange in ascending height order, from `start`, with no gap.
2. Each body is the block at that height on the responder's chain, sent as the stored serialization.
3. A responder sends at most `min(count, its max_blocks_per_response)` bodies in one exchange, and at most its advertised `max_response_bytes` of block bytes.
4. A responder MAY interleave the frames of different exchanges.
5. A responder sends no `Block` for an exchange after its ending.

Receiver rules (in check order; each names its outcome):

1. The header check's response rules (no live `GetBlocks` reservation, a payload above every reservation's remaining bytes, or more queued frames than the reservations owe) → close with `REG_CLOSE_6`, `REG_CLOSE_7` or `REG_CLOSE_8`.
2. The block header at the start of `block` does not decode → close with `BSYNC_CLOSE_13`.
3. The header's hash is not the next expected hash of any live range → the requester retires the session, keeps the connection and defers the peer (section 6.4, rule 5). This is not a fault: the peer may serve another branch.
4. The block's length exceeds the matched range's remaining block bytes (`B` of the response cap minus the block bytes already received) → close with `BSYNC_CLOSE_14`.
5. The frame needs more bytes than the matched range's reservation has left (see "Responses and reservations" in [02](02-handshake-sessions-and-regulation.md)) → close with `REG_CLOSE_7`. Rules 1 and 3 exclude every other refusal of the response claim.
6. `block` does not decode as one block, or bytes follow the block → close with `BSYNC_CLOSE_15`.
7. The first transaction carries no coinbase height, or that height differs from the authorized height → close with `BSYNC_CLOSE_16`.
8. The transaction Merkle root differs from the header's `merkle_root`, or two transactions have the same txid → close with `BSYNC_CLOSE_17`.
9. Otherwise the requester accepts the body. When the node no longer needs the body, it drops the body without penalty. Even if a remote close cancels the routine while it waits for a sequencer permit, the routine still finishes decoding and checking an already-received body frame so a remote close cannot bypass rules 6 to 8.
10. The verifier later finds that the body does not match a value that the header chain authenticates: the transaction Merkle root, the authorizing data root of ZIP 244, or the header's `block commitments` field (the NU5 chain history and authorizing data commitment) → close the connection that delivered the body with `BSYNC_CLOSE_18`, if that connection is still open.

### 4.4 `BlocksDone` (type 4, stream 6)

Purpose: ends an exchange in which the responder sent at least one body.
Role: response to type 2; ends the exchange.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `tag` | `u8` | `4` |
| 1 | 4 | `start` | `height` | The request's `start`. |
| 5 | 4 | `count` | `u32le` | `1..=128`. The number of bodies sent. |

Sender rules:

1. A responder sends `BlocksDone` after the last body of an exchange in which it sent at least one body.
2. `count` equals the number of bodies it sent in the exchange.

Receiver rules (in check order; each names its outcome):

1. The header check's response rules → close with `REG_CLOSE_6` or `REG_CLOSE_8`.
2. A height above 2,147,483,647 or `count` outside `1..=128` → close with `BSYNC_CLOSE_11`.
3. No live range starts at `start`, or `count` differs from the number of bodies received for that range → close with `BSYNC_CLOSE_12`.
4. Otherwise the exchange ends. The requester retries the heights that the response did not cover.

### 4.5 `RangeUnavailable` (type 5, stream 6)

Purpose: ends an exchange in which the responder sent no body.
Role: response to type 2; ends the exchange.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `tag` | `u8` | `5` |
| 1 | 4 | `start` | `height` | The request's `start`. |
| 5 | 4 | `count` | `u32le` | `1..=128`. At most the requested `count`. A Zakura responder sends the requested `count`. |

Sender rules:

1. A responder sends `RangeUnavailable` when it sends no body for the exchange: it does not hold the block at `start`, the block exceeds its `max_response_bytes`, or a local failure stopped it first.

Receiver rules (in check order; each names its outcome):

1. The header check's response rules → close with `REG_CLOSE_6` or `REG_CLOSE_8`.
2. A height above 2,147,483,647 or `count` outside `1..=128` → close with `BSYNC_CLOSE_11`.
3. No live range starts at `start`, the requester already received a body for that range, or `count` exceeds the requested `count` → close with `BSYNC_CLOSE_12`.
4. Otherwise the exchange ends. The requester retries the whole requested range from other peers first (section 6.4).

Worked example: a peer requests `GetBlocks(start = 100, count = 2)` from a Zakura responder (`max_blocks_per_response = 1`). If the responder holds block 100, it truncates its read to 1 block, sends `Block(100)`, and ends with `BlocksDone(100, 1)`. If the responder lacks block 100, it sends no `Block` and ends with `RangeUnavailable(100, 2)`, echoing the original requested count `2` even though it truncated the read to 1.

## 5. Protocol

### 5.1 Session lifecycle

1. When a session starts, the node checks its own side: the negotiated stream version is 3, the capability bit is negotiated, and its outbound queue for the stream holds at least 2 frames. When a check fails, the node closes the connection as a neutral close (`IncompatibleConfiguration`).
2. The node ends a new session without a fault when block sync has parked the peer, or when its session limit for the connection's direction or its setup limit is full (section 6.6). See "Collisions and unwanted sessions" in [02](02-handshake-sessions-and-regulation.md).
3. Each end sends its `Status` (section 5.4).
4. Each end may act as requester and as responder on the same stream.
5. When the session ends, the requester drops its reservations, and the heights it has not received return to the work queue. The responder drops its commitments.
6. The collision winner reopens after the backoff in [02](02-handshake-sessions-and-regulation.md) only when it wants a session with the peer: the peer is not parked and a session slot is free. After a park on this connection has expired, it also needs one of two conditions: block sync does not own block application, or the header chain reports at least one missing body.
7. While a session is between teardown and reopen backoff on an active connection, block sync keeps a session-gap ownership claim for the connection so discovery does not treat itself as sole owner and close the connection mid-reopen ([03](03-reactor-discovery.md)).

### 5.2 Request and response exchange

1. The requester reserves the range (section 4.2) and sends `GetBlocks`.
2. The responder admits the request as a commitment and records its range for the overlap check of section 4.2.
3. The responder shortens the range to `min(count, its max_blocks_per_response)` heights.
4. The responder reads the stored blocks from `start` and stops at the first height it does not hold, at the shortened count, or before a block that would take the exchange's block bytes above its `max_response_bytes`.
5. The responder sends one `Block` per body and then one ending: `BlocksDone` with the number of bodies sent, or `RangeUnavailable` with the requested `count` when it sent no body.
6. When a local failure stops the responder after `k` bodies, it sends the same ending for `k`, and the connection stays open.
7. The commitment and the overlap record end when the ending enters the responder's output queue.
8. A requester matches each body by its header hash and each ending by its `start`. Exchanges may finish in any order.
9. A requester's local timeout, a reorg or a sequencer reset never removes the reservation of a request whose frame has started to be written. The requester abandons the range and starts its retirement clock. The responder's frames for that exchange still pass the checks of section 4. A request that expires before its frame starts to be written (section 6.1, rule 12; section 6.4, rule 2) loses its reservation, because the responder never receives it.

### 5.3 Ending rules

1. A responder ends every admitted request with one ending (see "Requests and commitments" in [02](02-handshake-sessions-and-regulation.md)).
2. `BlocksDone.count` equals the bodies sent, and is at least 1.
3. A responder sends `RangeUnavailable` only when it sent no body, with a `count` of at most the requested `count`.
4. A requester accepts no frame of an exchange after its ending.
5. A requester waits for an ending for 32 s (`request_timeout × 4`) of time that is not a read pause, from the moment its retirement clock starts. When the range's last body arrives, the clock starts late by the time that the bodies still owed by the session's other ranges need at 256 KiB/s. That allowance counts at most 2,000,000 B per range and at most 22,000,000 B in total. A missed ending is a stall (section 5.5).

### 5.4 Status pacing

Sender rules:

1. A node offers its `Status` when the session starts. The connection's first `Status` counts as a new tip.
2. A `Status` whose `servable_high` is above that of the last queued `Status` waits only for the row's cadence: at least 1 s after the previous `Status`.
3. Any other `Status` waits at least `max(30 s, status_refresh_interval)` after the previous `Status`. This covers a raised `servable_low`, a lowered `servable_high`, a new `tip_hash`, new limits, and a repeat of the same `Status`.
4. Until it has received the peer's `Status`, the node offers its own `Status` again under rule 3.
5. When the node applies a peer's `Status` and its reply meter allows (one reply per `status_refresh_interval`, 1 s by default), the node offers its own `Status` under rules 2 and 3.
6. When its previous `Status` is still unwritten or the outbound queue is full, the node offers again after 100 ms.
7. The cadence state, the last queued `Status`, the last applied peer `Status` and the receive pacing state are connection-scoped. A reopen keeps them (see "State that survives a reopen" in [02](02-handshake-sessions-and-regulation.md)). A new session applies the last applied peer `Status` at once.

Receiver rules:

1. The node applies a `Status` at most once per `min(status_refresh_interval, 1 s)`.
2. Each such period also allows one extra `Status` that changes the servable range.
3. The node holds any other `Status` that changes the published range or limits until the period allows it. A newer `Status` replaces the held one. A `Status` that changes neither is dropped and cancels the held one.

### 5.5 Liveness and stalls

A requester's session stalls when one of these holds:

1. **Block progress.** The requester has requests outstanding or a no-progress episode runs, and the requester has accepted no body before its liveness deadline. A written request that times out leaves the outstanding requests, but it does not end the episode.
   - The deadline is 32 s (`request_timeout × 4`) after the first request of the no-progress episode, or after the last accepted body.
   - Each accepted body resets the deadline.
   - The deadline also adds the time that the bytes still owed need at 256 KiB/s, using the larger of the bytes owed by outstanding requests and the bytes still owed by all live ranges (including abandoned timed-out ranges that have not yet received their ending). That term counts at most 2,000,000 B, about 7.63 s.
   - One extra `request_timeout` (8 s) is allowed per episode, only while the requester's own outbound queue has been full for less than `request_timeout`.
2. **Missing ending.** An ending is overdue under rule 5 of section 5.3.
3. **Stream failure.** The peer resets or finishes the stream, or a read or a write times out, while the requester has outstanding requests or an armed block-progress deadline.

A session with no outstanding request, no running no-progress episode and no live range never stalls.
Read pauses do not count toward the ending deadline.

The node handles stalls with its own escalation, which replaces rules 1 and 2 of "Stalls" in [02](02-handshake-sessions-and-regulation.md) (Appendix B, note 7):

- On the first stall, it retires the session and parks the peer for `no_progress_peer_cooldown` (180 s). While the park lasts, the node admits no block-sync session with the peer on any connection. The park record names the connection of the stall and outlives that connection.
- When the park expires, the node admits a new session under rule 6 of section 5.1.
- A stall in the first session that the node admits on the same connection after the park expired closes the connection as a neutral close with cause `StallPolicy`. A stall in any later session parks the peer again, as the first bullet describes.

## 6. Local policy

### 6.1 Download scheduling

1. Each session runs one peer routine. The peer routine reads the stream, checks and decodes bodies, runs the request window controller and sends requests. No central task schedules downloads.
2. The reactor fills a node-wide work queue with the heights whose bodies the header chain reports missing, together with their expected hashes and body-size hints ([04](04-reactor-header-sync.md)).
3. The reactor queries the header chain for more heights when the pending heights plus the unreceived in-flight heights fall below the low-water mark: `max(status peers, 1) × min(max_inflight_requests from the local configuration, 32,768)`, at least 1 and at most 36,768 (32,768 + 4,000). Status peers are the peers whose `Status` the node has applied. The mark ignores the limits that peers advertise: at the defaults it is 32,000 heights for 1 status peer and saturates at 36,768 for 2 or more. One query asks for at most 4,000 heights. A failed query retries after 250 ms.
4. On a node at verified tip 0 whose best header is at least 400, the reactor waits up to 30 s for header sync to settle before its first body query.
5. The reactor skips a height that the work queue holds or that a peer routine has outstanding with the same hash. It also skips a height whose body a body claim covers, or that a grace hold covers inside the BPv1 window (section 6.7).
6. Each height above the download floor is pending or in flight, never both, and has at most one owning request in the work queue.
7. A peer routine fills its free request room in one pass: the floor lane first, then the above-floor lane (section 6.3). Each request asks for one block (`count = 1`).
8. A routine takes only heights in the peer's servable range.
9. Each request reserves its estimated body bytes. The estimate is the body-size hint ([04](04-reactor-header-sync.md)), clamped to `1,024 ..= 2,000,000` B, or 2,000,000 B when the hint is 0 or absent. The hint is unauthenticated, so it only sizes the byte charge. A retry never estimates below the largest size received for that height.
10. A peer that has not yet delivered a body gets one request (`initial_block_probe_requests`). After its first body, a peer gets at most 64 requests (`max_requests_without_block_progress`) without an accepted body.
11. A requester stops at 4,096 live ranges per session, at 64 ranges that have all their bodies and still wait for an ending, and at the peer's advertised `max_inflight_requests`. No requester sends a request while all sessions together hold 32,768 live ranges.
12. Before a request's frame starts to be written, a sequencer reset, a revocation, or a body claim or grace hold on one of its bodies expires the request (section 6.7). An expired request costs the peer nothing.

### 6.2 Request window control

Each peer routine sizes its request window with a controller modelled on BBR (Bottleneck Bandwidth and Round-trip propagation time), which sizes the bytes in flight from the measured BtlBw and RTprop.

1. Each completed request gives one request round-trip sample and one delivery-rate sample. The delivery rate is the body bytes that the peer delivered since its last completed delivery before the request was queued, or since the request was queued when no such delivery exists, divided by the time since that instant. The divisor is at least the previous RTprop, or this request round trip when no RTprop exists, and at least 0.1 ms.
2. RTprop is the minimum request round trip over `bbr_rtprop_window` (10 s). BtlBw is the maximum delivery rate over `bbr_delivery_rate_window` (10 s).
3. The target window is `BDP × bbr_cwnd_gain_percent / 100` (gain 3), clamped to `bbr_min_cwnd_bytes ..= bbr_max_cwnd_bytes` (2,524,288 B to 32 MiB). Before the first completed request, the target window is `bbr_min_cwnd_bytes`. The controller changes the target window only at a completed request, at a timeout (rule 5) and at the end of a probe phase (rule 6). The target window keeps its value when the samples leave their windows. In this section, the minimum is `bbr_min_cwnd_bytes` and the maximum is `bbr_max_cwnd_bytes`.
4. A delay ceiling guards against a queue on the path. It starts unbounded. The controller updates it at each completed request outside the probe phase of rule 6.
   - The controller keeps a moving average of request round trips with weight 0.25.
   - It computes the expected request round trip: the size-stripped RTprop plus the body's transfer time at BtlBw. A size-stripped sample is `request round trip − body bytes / BtlBw`, kept between 0.1 ms and the request round trip, or the request round trip itself while no BtlBw exists. The size-stripped RTprop is the minimum of these samples over `bbr_rtprop_window`.
   - When the average exceeds the expected request round trip × `bbr_delay_gradient_percent / 100` (1.5), the ceiling drops to 0.9 × `max(min(target window, delay ceiling), minimum)`, and never below the minimum.
   - Otherwise the ceiling grows by one eighth of itself.
5. Requests that time out together multiply the target window by 0.85 once, never below the minimum. They also lower the delay ceiling to at most the new target window.
6. The controller changes phase only when a request completes. The first completion at least `bbr_probe_rtt_interval` (10 s) after the session's first completion, or after the end of the last probe phase, starts a probe phase. In the probe phase the request window is `round(minimum × (1 − w × (1 − reliability)))` (rule 8). The first completion after which the bytes reserved for outstanding requests are at most the minimum starts a hold. The first completion at least `bbr_probe_rtt_duration` (200 ms) after the hold started ends the probe phase and sets the target window from the current BDP. A timeout in the probe phase changes neither the target window nor the delay ceiling.
7. Reliability uses a moving average with weight 0.1.
   - A completed request, or a late body for a timed-out request, adds a success.
   - Each timed-out request adds a failure.
   - An ending that leaves heights unreceived adds one failure per request.
8. Outside the probe phase, the request window is `round(min(max(min(target window, delay ceiling), minimum), maximum) × (1 − w × (1 − reliability)))`, where `w` is `bbr_reliability_weight_percent / 100` (1). The request window can reach 0, which stops requests to a peer that drops them.
9. Until the controller has a BDP sample from the last 10 s, it also limits requests to `initial_inflight_requests` (64) plus the floor bypass.
10. The byte room for a new request is the request window, plus the floor bypass for floor requests, minus the bytes reserved for outstanding requests. A routine sends a request while the byte room is at least 1 B. The request's one body may exceed the byte room; section 6.5, rule 10, bounds the excess.

### 6.3 Floor handling

Block sync does not send the same height to two peers at once. It bounds the wait for the floor height with these rules instead:

1. **Floor lane.** A routine first looks for the lowest pending height at or below the floor height in the peer's servable range.
2. **Preferred carrier.** The routine leaves that height to another peer when the other peer serves it, has free request room, is not in a read pause, and has a lower RTprop. When this peer has only floor-bypass room, an equal RTprop also wins. A peer without an RTprop sample ranks last.
3. **Floor bypass.** A floor request may use `round(floor_bypass_slots × (1 − w × (1 − reliability)))` extra requests above the request window: 2 for a reliable peer. Each extra request adds byte room equal to the mean reserved bytes of the peer's outstanding requests, or 2,000,000 B when it has none.
4. **Floor deadline.** A floor request to a peer with a delivery-rate sample gets the short deadline base of section 6.4, rule 1.
5. **Floor watchdog.** The reactor wakes at the earliest deadline among the requests for the floor height. It revokes the height from that request and returns it to the work queue for another peer. The revoked request stays on the wire, and the node drops its late body. When more than two peers serve the height and the revoked request had started to be written, that peer avoids the height for `floor_peer_avoid_cooldown` (8 s).

### 6.4 Request deadlines and retry

1. A request's deadline is its queue time plus a base plus a transfer time.
   - The base is `floor_rescue_timeout` (2 s) for a floor request to a peer with a delivery-rate sample from the last `bbr_delivery_rate_window` (10 s), and `request_timeout` (8 s) for any other request.
   - The transfer time covers the request's bytes and the earlier unreceived responses on the stream, at `max(BtlBw, 256 KiB/s)`.
2. On a deadline, a request whose frame was never written ends without a penalty.
3. Any other expired request is a timeout. The target window shrinks (section 6.2), the requester abandons the range (section 5.2), and the heights return to the work queue.
4. After a timeout, a `RangeUnavailable` or a short `BlocksDone`, the routine avoids the returned heights for 50 ms, so that other peers can take them first.
5. A `Block` that matches no next expected hash (rule 3 of section 4.3) defers the peer, for 32 s (`request_timeout × 4`), for every body that the session's live ranges still expect and the work queue still wants. The node keeps at most 8,192 supplier deferrals and skips the rest.

### 6.5 Sequencing and memory bounds

1. One sequencer task orders bodies. It reads received bodies from its **sequencer input**. It holds each body above the download floor in its **reorder buffer** until every lower height has arrived. It then moves the contiguous run to the **application backlog**, the bodies that wait for or are in submission to the verifier, and advances the floor.
2. Only the body at the floor height keeps a decoded copy in the reorder buffer. Other buffered bodies keep their serialized bytes and are decoded again when they reach the floor.
3. Heights in the commit window are always requestable and retainable, so that a checkpoint range can complete. A request never covers heights both inside and above the commit window.
4. Above the commit window, the node refuses new requests when its estimated look-ahead memory reaches `max_reorder_lookahead_bytes` (1,536 MiB) or when it holds or has reserved 262,144 bodies. A request starts only while the remaining room is at least 1 B. Its first body may exceed the room; every further body of the request stays within it.
5. The estimated look-ahead memory is the sum of three terms:
   - the serialized bytes in the reorder buffer, the application backlog and the sequencer input;
   - the bytes reserved for above-floor requests;
   - the larger of 4 × (the sequencer input bytes plus the submitted bytes) and the measured decoded size.
6. The sequencer checks each received body above the commit window again. It refuses the body when the serialized bytes of the reorder buffer and the application backlog, plus the body's size, exceed `max_reorder_lookahead_bytes`, or when those hold 262,144 bodies. The height of a refused body returns to the work queue and waits there until the verified tip moves.
7. Above the last checkpoint, decoded submitted bodies hold at most 512 MiB. Bodies past that limit wait in serialized form.
8. The node keeps up to `max(max_submitted_block_applies, 401)` bodies submitted to the verifier at once.
9. All requests together reserve at most `max_inflight_block_bytes`: `bbr_max_cwnd_bytes × block-sync connections` by default (32 MiB × 102 = 3,422,552,064 B). A floor request may exceed that budget within the per-session cap.
   Block-sync connections are `min(max_inbound_peers + max_outbound_peers, total connections)`, where total connections are the ordinary connection slots plus the funded places of [02](02-handshake-sessions-and-regulation.md), section "Peer memory budget and connection count": 92 + 10 = 102 at defaults.
10. One session reserves at most `bbr_max_cwnd_bytes + 2,000,000` B for above-floor requests, and `floor_bypass_slots × 2,000,000` B more for floor requests.
11. A peer routine decodes bodies of 64 KiB or more on the blocking thread pool, and smaller bodies inline.
12. The inbound queue of 8 frames bounds the raw frames that one session holds before decode: about 10 frames, about 20 MB, counting the frame being read and the frame being decoded.
13. A submission detached by a sequencer reset or local failure stays charged against the submission count, submission bytes and decoded-body window until the driver finishes it. A node-wide decoded-block pool bounds concurrent decoded blocks alongside the request byte budget; any accounting fault in the byte budget or decoded-block pool closes block-sync admission and stops the node ([09](09-node-integration-and-dual-stack.md), section "Block-sync driver").

### 6.6 Serving limits

1. The node funds serving bookkeeping from a 512 MiB budget across all block-sync session slots `S` (inbound plus outbound peer limits; 512 at the defaults). Each session costs 144 KiB plus 160 B per commitment, counting twice the advertised limit.
2. The advertised request limit is `min(configured max_inflight_requests, ((512 MiB / S) − 147,456) / 320)`. At the defaults it is 2,816.
3. The node refuses to start when `S` exceeds 3,633, because 3,634 slots fund no commitment.
4. The node runs at most 24 read-and-encode jobs at once, and at most 12 for one peer.
5. Each peer may hold at most 64 MiB of unsent responses. The node may hold `64 MiB × block-sync connections` (6,528 MiB at 102 connections) unless `node_serve_output_bytes` sets another value. A value below 64 MiB becomes 64 MiB.
6. Each direction admits at most 256 block-sync sessions (`peer_limits`). At most `peer_limits.max_pending_escalations` (32) sessions are in setup at once: a session takes a setup slot when its setup starts and frees it at admission. While outbound sessions are enabled, inbound sessions hold at most 31 of those setup slots.
7. The node sends whole ranges in the order their reads finish.

### 6.7 BPv1 body claims

Block sync does not fetch a body that BPv1 claims or that a grace hold covers. See the shared body claims in [09](09-node-integration-and-dual-stack.md). Block sync checks the claims at three points:

1. When the reactor adds needed heights to the work queue, it skips a height whose body BPv1 claims, or that a grace hold covers inside the BPv1 window ([09](09-node-integration-and-dual-stack.md)). The check can itself put a grace hold on the body, for one metadata grace ([07](07-reactor-bpv1.md)), when a BPv1 peer is live and the height lies in the BPv1 window.
2. When a routine takes work, it skips a body that a body claim or a grace hold covers. Such a body ends a contiguous run.
3. When a request's frame is about to be written, the node checks every body in it under the claims lock. When a body claim or a grace hold covers any body, the request expires unwritten. A frame that has started to be written stays on the stream.

Each wakeup of the body claims ([09](09-node-integration-and-dual-stack.md), section "Wakeups"), and the expiry of the earliest claim or grace hold, wakes the routines and makes the reactor query its needed bodies again.

### 6.8 State scope

| State | Scope |
|---|---|
| Reservations, retirement clocks, outstanding requests, request window controller, retry avoidance, commitments, overlap records | Session |
| `Status` cadence, last queued `Status`, last applied peer `Status`, receive pacing state | Connection |
| Work queue, byte budget, the 32,768 node-wide live-range entries, sequencer, peer registry, park records (one per peer), supplier deferrals, serving job and output limits (section 6.6) | Node |

## 7. Closes

Fault rows that block sync triggers:

| Row | Trigger | Check point |
|---|---|---|
| `BSYNC_CLOSE_5` | The payload's first byte differs from the frame's `message_type`. | Before decode |
| `BSYNC_CLOSE_6` | A `Status` field is out of range. | `Status` decode |
| `BSYNC_CLOSE_7` | A `GetBlocks` height or count is out of range. | `GetBlocks` decode |
| `BSYNC_CLOSE_9` | A `GetBlocks` overlaps a live served range. | Responder admission |
| `BSYNC_CLOSE_11` | An ending's height or count is out of range. | Ending decode |
| `BSYNC_CLOSE_12` | An ending matches no live range or disagrees with the bodies received. | Ending claim |
| `BSYNC_CLOSE_13` | A `Block` header does not decode. | Before the body decode |
| `BSYNC_CLOSE_14` | A body exceeds its range's remaining block bytes. | Response claim |
| `BSYNC_CLOSE_15` | A `Block` does not decode as one block, or has trailing bytes. | Body decode |
| `BSYNC_CLOSE_16` | The body has no coinbase height, or it differs from the authorized height. | After the body decode |
| `BSYNC_CLOSE_17` | The transactions do not match the header's Merkle root, or repeat a txid. | After the body decode |
| `BSYNC_CLOSE_18` | The verifier proves the delivered body was altered. | After verification |

`BSYNC_CLOSE_2`, `3`, `4` and `19` exist in the code but cannot fire on a QUIC stream (Appendix B).
Rows `1`, `8` and `10` are unassigned.

Generic rows that the block-sync stream triggers (see the `REG_CLOSE_*` rows in [02](02-handshake-sessions-and-regulation.md)): `REG_CLOSE_1` to `REG_CLOSE_4` in the header check, `REG_CLOSE_5` for commitments, and `REG_CLOSE_6` to `REG_CLOSE_8` for response frames. `REG_CLOSE_9` cannot fire on stream 6 because `GetBlocks` is its only request row.

Neutral outcomes:

| Event | Outcome |
|---|---|
| A `Block` header matches no next expected hash | The requester retires the session and keeps the connection (section 4.3, rule 3). |
| A stall in the first session that the node admits on a connection after that connection's park expired | Neutral close, `StallPolicy`. |
| Any other stall | The node retires the session and parks the peer for 180 s. |
| Stream version, capability bit or outbound queue check fails (section 5.1) | Neutral close, `IncompatibleConfiguration`. |
| A parked peer, or a full session limit | The node ends the session without a fault. |
| A local read or encode failure while serving | The responder sends the failure ending (section 5.2). The connection stays. |
| A panic in a serving task | Neutral close, `LocalCancellation`. |

The node also records misbehavior reports: a malformed body, a body that fails the checks of section 4.3, a body that does not match its requested header, and a body that the verifier rejects.
A misbehavior report closes no connection by itself, except the proof of alteration in rule 10 of section 4.3. Rules 6 to 8 of section 4.3 close through their own rows.

## 8. Constants and configuration

| Name | Value | Use |
|---|---:|---|
| Largest block | 2,000,000 B | `Block` bound; size estimates; floor bypass |
| `MAX_BS_BLOCKS_PER_REQUEST` | 128 | `GetBlocks` and ending `count` bound; `max_blocks_per_response` bound |
| `MAX_BS_MESSAGE_BYTES` | 3,145,728 B | Payload part of the frame cap; bound in the body decoder |
| `MAX_BS_FRAME_BYTES` | 3,145,736 B | Frame cap |
| `MAX_BS_RESPONSE_BYTES` | 33,554,432 B | `max_response_bytes` bound |
| `MAX_BS_INFLIGHT_REQUESTS` | 32,768 | `max_inflight_requests` bound; `GetBlocks` row `max_in_flight`; node-wide live-range cap |
| `Status` cadence | 602; 500 ms; 1 s | Capacity, refill interval, send interval |
| Correction interval | 30 s | Least gap before a `Status` that announces no new tip |
| Status retry | 100 ms | Retry when the previous `Status` is unwritten or the queue is full |
| `BS_BLOCKS_PER_RESPONSE` | 1 | Advertised `max_blocks_per_response`; requested `count` |
| Inbound queue depth | 8 frames | Stream inbound queue |
| Session reservations | 4,096 | Live ranges per session |
| Pending endings | 64 | Fully received ranges that wait for an ending |
| Serving bookkeeping budget | 512 MiB | Section 6.6 |
| Session allowance | 147,456 B (144 KiB) | Section 6.6 |
| Bytes per commitment | 160 B | Section 6.6 |
| Serving session slots | at most 3,633 | Startup check |
| Node and peer serving jobs | 24 and 12 | Section 6.6 |
| Peer serving output | 64 MiB | Twice the QUIC send window |
| Deadline minimum rate | 262,144 B/s (256 KiB/s) | Deadlines, liveness, ending allowance |
| Liveness multiplier | 4 | Liveness deadline = `request_timeout × 4` |
| Commit window | 401 heights | Section 6.5 |
| Look-ahead body cap | 262,144 | Section 6.5 |
| Decoded memory factor | 4 | Section 6.5 |
| Decoded submission window | 512 MiB | Above the last checkpoint |
| Checkpoint range bytes | 802,000,000 B | Lowest `max_reorder_lookahead_bytes` |
| Size estimate floor | 1,024 B | Section 6.1 |
| Inline decode limit | 65,536 B (64 KiB) | Section 6.5 |
| Retry avoidance | 50 ms | Section 6.4 |
| Refill batch | 4,000 heights | Section 6.1 |
| Query retry | 250 ms | Section 6.1 |
| Empty-node header wait | 30 s; 400 heights | Section 6.1 |
| Supplier deferrals | 8,192 | Section 6.4 |
| Timeout shrink, delay weight, delay shrink, reliability weight | 0.85; 0.25; 0.9; 0.1 | Section 6.2 |
| `max_inflight_requests` | 32,000 | Clamped to `1..=32,768`; serving lowers the advertised value |
| `initial_inflight_requests` | 64 | Section 6.2 rule 9 |
| `max_response_bytes` | 33,554,432 | Clamped to `1..=33,554,432` |
| `max_inflight_block_bytes` | unset: `bbr_max_cwnd_bytes × block-sync connections` | 0 refuses startup; a positive value of at most 2,000,000 becomes 2,000,001 |
| `max_reorder_lookahead_bytes` | 1,610,612,736 (1,536 MiB) | 0 refuses startup; a positive value below 802,000,000 becomes 802,000,000 |
| `max_submitted_block_applies` | 401 | Clamped to at least 401 |
| `request_timeout` | 8 s | Below 1 ms refuses startup |
| `floor_rescue_timeout` | 2 s | Clamped to 1 ms ..= `request_timeout` |
| `no_progress_peer_cooldown` | 180 s | Clamped to at least 1 ms |
| `floor_peer_avoid_cooldown` | 8 s | Clamped to at least 1 ms |
| `initial_block_probe_requests` | 1 | 0 refuses startup |
| `max_requests_without_block_progress` | 64 | 0 refuses startup |
| `status_refresh_interval` | 1 s | Section 5.4 |
| `size_deviation_tolerance` | 200 (percent) | Body-size hint ([04](04-reactor-header-sync.md)) mismatch metric only |
| `bbr_cwnd_unit` | `bytes` | `blocks` counts requests instead of bytes |
| `bbr_cwnd_gain_percent` | 300 | Below 100 refuses startup |
| `bbr_min_cwnd_bytes` | 2,524,288 B | 0 refuses startup |
| `bbr_max_cwnd_bytes` | 33,554,432 B (32 MiB) | Below `bbr_min_cwnd_bytes`, or a receive share above 256 MiB, refuses startup |
| `bbr_min_cwnd` | 4 | Minimum request window under `blocks` |
| `bbr_delay_gradient_percent` | 150 | Below 100 refuses startup |
| `bbr_reliability_weight_percent` | 100 | Above 100 refuses startup |
| `bbr_probe_rtt_interval` | 10 s | At or below `bbr_probe_rtt_duration` refuses startup |
| `bbr_probe_rtt_duration` | 200 ms | Section 6.2 |
| `bbr_rtprop_window`, `bbr_delivery_rate_window` | 10 s each | Section 6.2 |
| `peer_limits.max_pending_escalations` | 32 | Setup slots; section 6.6 |
| Ending allowance | 2,000,000 B per range; 22,000,000 B in total | Section 5.3 |
| Delay ceiling growth | One eighth per completed request | Section 6.2 |
| Delivery-rate divisor floor | 0.1 ms | Section 6.2 |
| Outbound queue minimum | 2 frames | Section 5.1 |
| `floor_bypass_slots` | 2 | Sections 3 and 6.3 |
| `peer_limits.max_inbound_peers`, `max_outbound_peers` | 256 each | Sessions per direction; `S` in section 6.6 |
| `node_serve_output_bytes` | unset: 64 MiB × block-sync connections | A value below 64 MiB becomes 64 MiB |

## 9. Invariants

1. A conformant responder never causes a block-sync fault close at a conformant requester, and the reverse holds too.
2. Every admitted `GetBlocks` gets one ending, also after a local failure.
3. A requester never accepts a body whose header hash is not the next expected hash of a live range.
4. A requester accepts a body only when its coinbase height equals the authorized height and its transactions match the header's Merkle root.
5. A local timeout never turns a conformant response into a fault: the reservation of a request whose frame has started to be written ends only with its ending or with the session.
6. Each height above the download floor has at most one owning request in the work queue.
7. A requester never sends a range that overlaps a range whose ending it has not received.
8. Above the commit window, the look-ahead stays within `max_reorder_lookahead_bytes` and 262,144 bodies, except for the bodies of requests already granted.
9. Heights in the commit window are always requestable and retainable.
10. Block sync never writes a request for a body that BPv1 claimed before the write started.
11. A stall never records a fault. A stall closes the connection neutrally only in the first session that the node admits on that connection after the connection's park expired.
12. A reopen does not reset the `Status` cadence or the inbound pacing. Neither a reopen nor a new connection ends a park before its deadline.

## Appendix A. Source map

All paths are under `crates/zakura-network/src/zakura/` unless noted.

| Section | Code |
|---|---|
| 3 Streams | `block_sync/service.rs` (`BLOCK_SYNC_SERVICE_STREAMS`, `block_sync_reactor_budget`, `BLOCK_SYNC_REACTOR_BUDGET`, `session_policy`), `transport/message_rule/budget.rs` (`Stream::receive_bound`), `handler.rs` (`reactor_shares`) |
| 3 Message table | `block_sync/regulated/wire.rs` (`RULES`, `Range::response_cap`, `LARGEST_SERVED_RESPONSE`) |
| 4 Messages | `block_sync/wire.rs` (tags, `decode_block`), `block_sync/regulated/wire.rs` (`validate_status`, `Range::new`, `decode_control`) |
| 4.3 `Block` checks | `block_sync/regulated/live_requester.rs` (`LiveRequester::authorize`), `block_sync/regulated/requester.rs` (`claim_block`), `block_sync/peer_routine.rs` (`check_frame_body`, `handle_frame`) |
| 4.3 rule 10 | `handler.rs` (`enforce_block_sync_misbehavior`), `block_sync/events.rs` (`proves_tampered_body`), `crates/zakura-header-chain/src/transition/types/event/body.rs` |
| 4.4, 4.5 Endings | `block_sync/regulated/requester.rs` (`finish`), `block_sync/regulated/serving.rs` (`ending`) |
| 5.1 Lifecycle | `block_sync/service.rs` (`add_peer`, `demand_for_session`, `finish_session`), `block_sync/peer_registry.rs` (`admit_session`, `park_session`) |
| 5.2 Exchange | `block_sync/regulated/serving.rs` (`Server::produce`, `encode_response`), `block_sync/regulated/session.rs` (`ServingSession::admit`), `regulation/serve.rs` |
| 5.3 Ending rules | `block_sync/regulated/requester.rs` (`abandon`, `retirement_deadline`, `bodies_ahead_of_ending`) |
| 5.4 Status pacing | `block_sync/regulated/status_sender.rs`, `block_sync/status.rs`, `block_sync/peer_routine/state/status.rs`, `block_sync/reactor/state.rs` (`local_status`), `block_sync/state.rs` (`BodyRetention::apply`) |
| 5.5 Liveness | `block_sync/peer_routine.rs` (`check_request_liveness`, `check_block_liveness`, `no_progress_stall`, `handle_stream_failure`), `block_sync/peer_routine/state/liveness.rs` |
| 6.1 Scheduling | `block_sync/reactor.rs` (`refill_low_water_target`, `handle_needed_blocks`, `BS_REQUEST_POOL_ENTRIES`), `block_sync/work_queue.rs`, `block_sync/work_queue/state.rs` (`estimate_bytes_with`, `take_budgeted`), `block_sync/peer_routine/fill.rs`, `block_sync/regulated/live_requester.rs` (`SESSION_RESERVATIONS`, `MAX_PENDING_ENDINGS`), `block_sync/peer_routine/state/status.rs` (`requester_stop`) |
| 6.2 Request window control | `block_sync/bbr.rs`, `block_sync/state.rs` (`DownloadWindow`), `block_sync/peer_routine/state.rs` (`fill_limits`), `block_sync/peer_routine/fill/plan.rs` (`plan_floor`, `plan_above_floor`) |
| 6.3 Floor handling | `block_sync/peer_routine/fill.rs` (`probe_floor`), `block_sync/peer_registry/state.rs` (`preferred_floor_candidates`), `block_sync/reactor.rs` (`cancel_expired_floor_claims`), `block_sync/reactor/state.rs` (`floor_cancel_avoids_peer`) |
| 6.4 Deadlines | `block_sync/admission.rs` (`request_deadline`), `block_sync/peer_routine/state/requests.rs` |
| 6.5 Memory | `block_sync/admission.rs` (`admit`, `retain_received_body`), `block_sync/sequencer.rs`, `block_sync/sequencer_task/state.rs`, `block_sync/config.rs` |
| 6.6 Serving limits | `block_sync/regulated/session.rs`, `regulation/sizing.rs`, `regulation/session_capacity.rs` (`SessionCapacity`) |
| 6.7 BPv1 claims | `crates/zakura-node-services/src/body_claims.rs` (`defer_to_bpv1`, `if_all_unclaimed`), `block_sync/work_queue/request_write.rs` (`try_start`) |
| 7 Closes | `transport/close.rs` (`CloseRow::BSYNC_CLOSE_*`) |
| 8 Configuration | `block_sync/config.rs` (`ZakuraBlockSyncConfig`, `validate`) |

## Appendix B. Implementation notes

1. `BSYNC_CLOSE_2`, `BSYNC_CLOSE_3` and `BSYNC_CLOSE_4` (unknown type, nonzero flags, payload length outside the row) cannot fire on a QUIC stream. The transport's header check rejects those frames first with `REG_CLOSE_2`, `REG_CLOSE_3`, `REG_CLOSE_4` or `REG_CLOSE_1`. The block-sync rows fire only on in-process test transports. This spec requires the generic rows.
2. `BSYNC_CLOSE_19` (a `Block` whose header matches no live range) is unreachable. The requester handles that case under rule 3 of section 4.3: it retires the session without a fault. This spec requires that retirement.
3. The misbehavior variants `StatusSpam` and `RangeUnavailable` exist, but production code never reports them.
4. `replace_legacy_syncer` always reads as `false`. `max_blocks_per_response` is ignored and logs a warning above 1. `bbr_probe_bw_gain_percent` (125) and `bbr_startup_growth_percent` (200) pass validation but nothing reads them. `peer_limits.inbound_queue_depth` sizes the internal reactor event channel (128) rather than stream 6's inbound queue (8). `peer_limits.outbound_queue_depth` is not enforced.
5. The code for ranges longer than one block (partial retry filtering, multi-body interleaving) is reachable only from other implementations' requests and from tests, because Zakura requests one block.
6. Floor diagnostics report zero available peers in all cases: the reactor hardcodes the value.
7. **Stall record ends with the readmitted session.** The node removes the park record when it admits the first session after the park expired. That session remembers the earlier stall only when it runs on the connection of the stall. When it ends without a stall, a later stall on that connection parks the peer again instead of closing the connection. The stall record is therefore session-scoped after readmission, as in transaction relay ([06](06-reactor-tx-relay.md), Appendix B, note 14). This spec requires the behavior of section 5.5. A re-implementation that keeps the park record until a readmitted session survives a full stall period also interoperates.

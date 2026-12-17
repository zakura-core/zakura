# 06 — Transaction relay specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/06](../../design/p2p/06-reactor-tx-relay.md).

## 1. Scope

Transaction relay moves unmined transactions between the transaction pools of native peers.
Each node announces the transactions its pool holds.
Each node fetches the transactions its peers announce and hands each body to its own pool for verification.

This document specifies the two streams of the service, its five messages, the exchange rules, the local policy that bounds the node's resources, the close conditions and the constants.

This document relies on:

- [00](00-architecture-and-registry.md) for the capability bit, the stream kinds and versions, the local send priority, the service ID and the stack-wide terms.
- [02](02-handshake-sessions-and-regulation.md) for wire primitives, frames, stream preludes, the header check, message roles, cadence, byte rate, sessions, reopen backoff, the peer memory budget, and the `CONN_CLOSE_*` and `REG_CLOSE_*` rows.
- [09](09-node-integration-and-dual-stack.md) for node startup, the transaction pool (its verification rules, slot limits and activation), and the legacy stack.

This document does not cover transaction validity (the Zcash protocol specification and its ZIPs), legacy-stack transaction gossip ([09](09-node-integration-and-dual-stack.md)), or planned changes.
[10](10-appendix-reserved-and-unmerged.md) lists planned changes to this service.

### 1.1 When the service runs

A node runs transaction relay when all three conditions hold:

1. The configuration key `network.zakura.tx_relay.enabled` is true. It is true by default.
2. The node runs the v2 stack (`p2p_stack` is `zakura` or `dual`).
3. The node's mempool implementation resolves to the core pool. The setting `default` resolves to the core pool on the v2 stack ([09](09-node-integration-and-dual-stack.md)).

A node that runs the service sets capability bit 11 and lists the service ID `tx-relay` both as a service it provides and as a service it seeks ([00](00-architecture-and-registry.md), [03](03-reactor-discovery.md)).
A node that runs the v2 stack without the service exchanges no transactions with its native peers, and logs a warning at startup.
A node counts the service's receive shares in its peer memory budget only when the service runs.

## 2. Terms

Stack-wide terms are in the glossary of [00](00-architecture-and-registry.md), among them pool, unconditional peer, txid and readmitted session.

| Term | Definition |
|---|---|
| **transaction id** | The 64-byte identity of one unmined transaction: its 32-byte txid followed by its 32-byte authorizing-data digest. Two transaction ids are equal only when all 64 bytes are equal. |
| **announce** | Queue a transaction id and its size for the session's next `Have`. |
| **queued announcement** | An announcement that waits for the session's next `Have` frame (section 6.1). |
| **sent announcement** | A transaction id that a session put into a `Have` frame and has not withdrawn. |
| **withdraw** | Stop treating an announcement as sent. A withdrawal sends nothing on the wire. |
| **suspended announcement** | A sent announcement that the node withdrew because the pool removed the transaction for a chain reset, and that the node restores without a new `Have` if the pool admits the transaction again. |
| **delayed announcement** | An announcement that waits for `advert_delay` before the node queues it. |
| **skip set** | A session's record of transaction ids the peer already has: ids the peer announced on this session, and ids whose bodies the peer supplied on any of its sessions. A `NotFound` from the peer and some pool removals take ids out of it (sections 4.5 and 6.1). The node announces no id in the skip set. |
| **buffered announcement** | An announced id that a session keeps without fetching it, because the session lacks the lead or has not received the peer's `Hello`. |
| **lead session** | The oldest live session with one peer. Only the lead session announces and fetches. |
| **peer key** | A 64-bit keyed hash of the peer's `NodeId`. The node keys node-scoped state by it, so the state survives reconnects. |
| **wanted entry** | The node-wide record of one transaction id that at least one session may fetch, or that one session is fetching. |
| **generation** | A number that the node assigns to a wanted entry when it creates it. A later entry for the same id has a higher generation. |
| **pending set** | A session's set of announced ids that it may fetch. Each member references one wanted entry generation. |
| **claim** | A session's exclusive right to fetch one wanted entry. At most one session holds the claim on an id. |
| **open request** | A `GetTxs` that the requester sent and for which it has received no `Tx` or `NotFound`. |
| **serve slot** | A responder's record of one accepted `GetTxs` whose answer its writer has not started. |
| **window** | The limit on `in_flight` (section 6.2): a session takes a new claim only while `in_flight` is below its window. |
| **slot request** | A session's request to the pool for a pool slot for one claimed id. It lasts from the claim until the pool answers (section 6.6). |
| **tried peer** | A peer that failed to deliver one wanted entry generation. The node does not ask it for that generation again. |
| **verdict** | The pool's one answer to a submitted body: admitted, rejected, no room, or local fault. |
| **charge** | What a rejected body earns its supplier: none, a cooldown, or a ban. |

In this document, an **announcement** is a transaction id, with its size, that a node has put or will put into a `Have`. A node's own announcement is delayed, queued, sent or suspended. In the Role lines of section 4, "announcement" names the message role of [02](02-handshake-sessions-and-regulation.md).

## 3. Streams

One session of transaction relay consists of one data stream and one state stream on one connection.
The two streams open and end together as one session ([02](02-handshake-sessions-and-regulation.md), sessions).
A session runs only on a connection on which both nodes set capability bit 11.

| Property | Data stream | State stream |
|---|---|---|
| Stream kind, version | 9, 1 | 10, 1 |
| Messages | `Have` (2), `Tx` (4) | `Hello` (1), `GetTxs` (3), `NotFound` (5) |
| Frame cap | 2,004,096 B (2,000,000 B body + 4,096 B) | 4,096 B |
| Receive share | 4 MiB (4,194,304 B) | 64 KiB (65,536 B) |
| Output share | 4 MiB (4,194,304 B) | 64 KiB (65,536 B) |
| Inbound queue depth | 16 frames | 64 frames |
| Outbound queue depth | 4 frames | 64 frames |
| Peer routine to writer queue | 20 items | 64 items |
| Write timeout | 10 s per frame | 10 s per frame |

Both streams are persistent.
The transport may lower an inbound queue depth to its per-stream limit ([02](02-handshake-sessions-and-regulation.md), per-connection limits).

**Open mode.** Only the connection initiator opens the streams.

**Reopen.** The service reopens.
After a session ends and the connection stays up, the initiator opens a new session after the reopen backoff of [02](02-handshake-sessions-and-regulation.md).
The initiator reopens whenever the connection is up, including while either node has parked the service with the other (section 5.7).

**Memory.** The two receive shares, 4,259,840 B per connection, count toward the peer memory budget of [02](02-handshake-sessions-and-regulation.md).
Each connection can also hold up to 2,143,366 B of output outside the output share: one `Tx` frame, counted at the frame cap (2,004,096 B), and one unwritten `Have`, counted at twice its largest payload (2 × 69,635 B) because Zakura encodes it in a buffer that grows by doubling.
The `Tx` frame sits outside the output share because the data writer builds it before it waits for room in the output share. The `Have` frame bypasses the output share (section 6.1).
Zakura adds these bytes for each admitted connection to a memory total that it logs at startup. The bytes do not count toward the peer memory budget, so they do not change the number of connections the budget admits.

**Request limit.** The `serves` field of `Hello` advertises how many `GetTxs` the sender answers at once (section 4.1).
Each node advertises it once per session, in its first frame on the state stream.

**Ordering.** Each stream delivers its frames in order.
The two streams are not ordered relative to each other.
A `Tx` follows, on the data stream, the `Have` that announced it.
A `GetTxs`, and a `NotFound` that the responder sends at once (section 5.3, rule 3), never wait behind a `Tx` upload. A `NotFound` that the data writer sends in place of a body (section 5.3, rule 2) waits behind the answers queued before it on the data stream.

**Stall.** A session stalls when one of these happens:

1. An open request reaches its give-up time (section 5.5).
2. The peer routine cannot queue a frame, because the writer queue of either stream is full.
3. A frame write on either stream exceeds the 10 s write timeout.

**Park after a stall.** The node parks the service with that peer for 180 s.
A stall in a readmitted session closes the connection.
Section 5.7 gives the full rule.

## 4. Messages

The messages use the frame and the wire primitives of [02](02-handshake-sessions-and-regulation.md).

| Type | Name | Stream | Role | Payload size |
|---:|---|---:|---|---|
| 1 | `Hello` | 10 | announcement; cadence capacity 3, refill interval 300 s, send interval 600 s | 6 B |
| 2 | `Have` | 9 | metered; 256,000 B/s, opening allowance 544,000 B, sender allowance 524,288 B | 69 to 69,635 B |
| 3 | `GetTxs` | 10 | request; `max_in_flight` 16, no cadence | 64 B |
| 4 | `Tx` | 9 | response to `GetTxs`; ends the exchange | 65 to 2,000,064 B |
| 5 | `NotFound` | 10 | response to `GetTxs`; ends the exchange | 64 B |

The header check of [02](02-handshake-sessions-and-regulation.md) runs on every frame with these payload bounds.
For a frame below the minimum it closes with `REG_CLOSE_4`. For a frame above the smaller of the inbound cap ([02](02-handshake-sessions-and-regulation.md), section "Frame") and the payload maximum plus 8, it closes with `REG_CLOSE_1`.

The transport runs no commitment or reservation checks for `GetTxs`, `Tx` and `NotFound`.
The requests-and-commitments and responses-and-reservations rules of [02](02-handshake-sessions-and-regulation.md) do not apply to this service, and `REG_CLOSE_5` to `REG_CLOSE_9` never fire on its streams.
The rules of this section and section 5 replace them.

### 4.0 `TxId`

A `TxId` is 64 bytes.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 32 | `mined_id` | `[u8; 32]` | The transaction hash, in Zcash internal byte order. |
| 32 | 32 | `auth_digest` | `[u8; 32]` | The authorizing-data digest of ZIP 244 for a v5 or later transaction. For a transaction before v5, 32 bytes of `0xFF`, as ZIP 239 defines for inventory. |

A receiver decodes a `TxId` whose `auth_digest` is 32 bytes of `0xFF` as the id of a transaction before v5.
It decodes any other `TxId` as the id of a v5 or later transaction.

### 4.1 `Hello` (type 1, stream 10)

Purpose: tells the peer how many requests the sender answers at once and the largest body the sender accepts.
Role: announcement; cadence capacity 3, refill interval 300 s, send interval 600 s.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 2 | `serves` | `u16le` | `1..=16`. The number of open requests the sender answers at once. |
| 2 | 4 | `max_tx_bytes` | `u32le` | `0..=2,000,000`. The largest `Tx` body, in bytes, the sender accepts. |

Sender rules:

1. A node MUST send exactly one `Hello` per session.
2. `Hello` MUST be the first frame a node writes on the state stream of the session. The node sends it when the session starts and does not wait for the peer's `Hello`.
3. Zakura sends `serves = 16` and `max_tx_bytes = 2,000,000`.
4. A node sends one `Hello` in each session even when sessions on one connection start less than 600 s apart. The `Hello` send interval does not bind across sessions, which departs from the cadence sender rule of [02](02-handshake-sessions-and-regulation.md). The receiver records an empty `Hello` bucket and delivers the frame (receiver rule 1), so the extra frames never close the connection.

Receiver rules (in check order; each names its outcome):

1. The header check and the cadence of [02](02-handshake-sessions-and-regulation.md) run. The state stream carries rows without a cadence, so the reader records an empty `Hello` bucket and delivers the frame.
2. The payload does not decode → close with `RELAY_CLOSE_3`.
3. A `Hello` already arrived on this session → close with `RELAY_CLOSE_4`.
4. `serves` is 0, `serves` is above 16, or `max_tx_bytes` is above 2,000,000 → close with `RELAY_CLOSE_5`.
5. Otherwise the receiver records the `Hello` and sets the session's window to `min(5, serves)`. If the session is the lead session, it moves its buffered announcements into the pending set (section 6.3).

A receiver MUST accept `max_tx_bytes = 0`.
Zakura then answers every `GetTxs` from that peer with `NotFound`.

Example (`serves = 16`, `max_tx_bytes = 2,000,000`; complete frame with 8-byte header): `0100000006000000100080841e00`.

### 4.2 `Have` (type 2, stream 9)

Purpose: announces transactions that the sender's pool holds, with their sizes.
Role: metered; 256,000 B/s, opening allowance 544,000 B, sender allowance 524,288 B.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | var | `entries` | `List<HaveEntry, 1, 1,024>` | 1 to 1,024 entries. |

`HaveEntry` (68 B):

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 64 | `id` | `TxId` | A transaction the sender's pool holds. |
| 64 | 4 | `size` | `u32le` | The length, in bytes, of the transaction's serialization. |

The payload is `CompactSize` count (1 or 3 bytes) plus 68 bytes per entry: 69 to 69,635 B.
Because `CompactSize` prefixes also consume tokens, announcing 8,000 entries in seven batches of 1,024 and one batch of 832 consumes `7 × (3 + 1,024 × 68) + (3 + 832 × 68) = 544,024 B`, requiring 24 B of refilled credit beyond the 544,000 B opening allowance.

Sender rules:

1. A node MUST announce only transactions its pool holds when it builds the frame.
2. `size` MUST equal the length of the transaction's Zcash serialization. That length is the length of the `Tx` body the sender sends for the id.
3. A node MUST pay the payload length from its sender byte bucket before it queues the frame, and MUST hold at most 524,288 paid bytes unwritten ([02](02-handshake-sessions-and-regulation.md), byte rate).
4. A node MAY send `Have` before it receives the peer's `Hello`.

Receiver rules (in check order; each names its outcome):

1. The header check and the byte rate of [02](02-handshake-sessions-and-regulation.md) run. A frame that the receiver's byte bucket cannot pay → close with `CONN_CLOSE_18`.
2. The payload does not decode: a count outside `1..=1,024`, a `CompactSize` that is not the shortest encoding, a count larger than the payload can hold, or bytes left after the last entry → close with `RELAY_CLOSE_3`.
3. No other check closes the connection. The receiver accepts repeated ids, entries in any order, `size = 0`, and `size` above 2,000,000.
4. The receiver records every id in the session's skip set.
5. The receiver ignores entries with `size` above 2,000,000, entries for ids its pool holds, and entries while the peer is in a cooldown. What it does with the other entries is local policy (section 6.3).

Reason for rule 3: a receiver that fetches an entry with a wrong size closes the connection when the body arrives (section 4.4), so an earlier check adds nothing.

### 4.3 `GetTxs` (type 3, stream 10)

Purpose: asks the peer for one transaction body.
Role: request; `max_in_flight` 16, no cadence.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 64 | `id` | `TxId` | An id the peer announced on this session. |

Sender rules:

1. A node MUST NOT send `GetTxs` on a session before it has received the peer's `Hello` on that session.
2. A node MUST NOT have more open requests on a session than the `serves` value of the peer's `Hello`.
3. A node MUST NOT send `GetTxs` for an id that has an open request on the session.
4. A node SHOULD send `GetTxs` only for an id the peer announced on the session. The peer answers any other id with `NotFound`.

Receiver rules (in check order; each names its outcome):

1. The header check of [02](02-handshake-sessions-and-regulation.md) runs.
2. The payload does not decode → close with `RELAY_CLOSE_3`.
3. The peer's `Hello` has not arrived on this session → close with `RELAY_CLOSE_6`.
4. The id holds a serve slot on this session → neutral close with cause `ResourceRefusal` (`RequestedTwice`, section 7.2).
5. The session already holds as many serve slots as the `serves` value of this node's own `Hello` (16 for Zakura) → neutral close with cause `ResourceRefusal` (`TooManyRequests`, section 7.2).
6. The responder applies the answer rules of section 5.3.

Reason for rules 4 and 5: the responder frees a serve slot when its writer starts the answer, a local event that the requester cannot see, so these closes blame nobody.

A responder MUST release a serve slot no later than when it hands the answer to the transport. It MUST apply every such release before it runs rules 4 and 5 on a `GetTxs` that arrives later. Otherwise a conformant requester that sends a new `GetTxs` as soon as an answer arrives can meet rule 4 or rule 5. Zakura's data writer reports the start of each answer to the peer routine before it hands the answer to the transport, and the peer routine reads every pending report before it checks a `GetTxs`.

### 4.4 `Tx` (type 4, stream 9)

Purpose: carries one requested transaction body.
Role: response to `GetTxs`; ends the exchange.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 64 | `id` | `TxId` | The id of the open request this frame answers. |
| 64 | var | `body` | bytes | 1 to 2,000,000 B. The transaction's Zcash serialization. It runs to the end of the payload. |

Sender rules:

1. A node MUST send `Tx` only to answer a `GetTxs` it accepted on the same session, with the same id.
2. `body` MUST be the serialization of the transaction whose transaction id equals `id`. Its length therefore equals the `size` the node announced.
3. A node MUST answer each accepted `GetTxs` with exactly one `Tx` or exactly one `NotFound`.

Receiver rules (in check order; each names its outcome):

1. The header check of [02](02-handshake-sessions-and-regulation.md) runs.
2. The payload does not decode → close with `RELAY_CLOSE_3`.
3. The session has no open request for `id` → close with `RELAY_CLOSE_9`.
4. The open request no longer holds a pool slot, because its deadline passed or the pool no longer needs the body (section 6.6) → end the request and drop the frame unread. No penalty.
5. The peer is in a cooldown (section 6.5) → end the request, give back its pool slot, and drop the frame unread. No penalty.
6. The body length differs from the `size` of the announcement that the request was made for → close with `RELAY_CLOSE_10`.
7. The body is not a valid transaction serialization, or bytes remain after the transaction → close with `RELAY_CLOSE_12`.
8. The transaction id of the decoded transaction differs from `id` → close with `RELAY_CLOSE_11`.
9. Otherwise the receiver ends the request, records the id in the session's skip set, and submits the body to the pool (section 6.6).

The receiver runs rules 3 to 6 before it decodes the transaction, so a late or unwanted body costs no decoding work.

### 4.5 `NotFound` (type 5, stream 10)

Purpose: says the sender will not send the body that one request asked for.
Role: response to `GetTxs`; ends the exchange.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 64 | `id` | `TxId` | The id of the open request this frame answers. |

Sender rules:

1. A node MUST send `NotFound` only to answer a `GetTxs` it accepted on the same session, with the same id.
2. A node MAY answer `NotFound` to any request. Section 5.3 lists when Zakura does.

Receiver rules (in check order; each names its outcome):

1. The header check of [02](02-handshake-sessions-and-regulation.md) runs.
2. The payload does not decode → close with `RELAY_CLOSE_3`.
3. The session has no open request for `id` → close with `RELAY_CLOSE_9`.
4. Otherwise the receiver ends the request and records the peer as a tried peer for the id. If the request still held a pool slot, the receiver also lowers the window (section 6.2) and reports the failed fetch to the pool (section 6.6). Unless the peer announced the id again while the request was open (section 5.2), the receiver also removes the id from the session's skip set, because the peer has said it lacks the body. The receiver then reconsiders announcing the id (section 6.1).

## 5. Protocol

### 5.1 Session start

When a session starts, each node does these things in order:

1. It decides whether the session may run. If the node has parked the service with this peer, it ends the session at once (section 5.7). It MAY first queue its `Hello`; Zakura does (Appendix B, note 2).
2. It queues its `Hello` as the first frame on the state stream.
3. If the session is the lead session, it announces every transaction its pool holds that is not in the session's skip set (section 6.1).

A node accepts `Have` frames that arrive before the peer's `Hello` and buffers their ids (section 6.3).
A node sends `GetTxs` only after it receives the peer's `Hello`.
Both nodes announce, fetch and serve; the protocol is the same in both directions.

### 5.2 Exchanges

One exchange is one `GetTxs` and its one answer.
The requester counts a request as open from the moment it sends `GetTxs` until its `Tx` or `NotFound` arrives.
The responder holds a serve slot from the moment it accepts `GetTxs` until its writer starts the answer.

A `Tx` answer travels on the data stream and a `NotFound` answer travels on the state stream.
A requester MUST accept, in either order, a `NotFound` for an open request and a `Have` that announces the same id again.
Zakura keeps the newer announcement in both orders: when an id is announced again while its request is open, a later `NotFound` for that request leaves the new announcement in place.

### 5.3 Answer rules

A responder that accepts a `GetTxs` (section 4.3, rules 1 to 5) answers it as follows.

1. The responder serves the body when all three conditions hold:
   - the id is a sent announcement of this session;
   - the pool holds a transaction whose 64-byte transaction id equals the requested id;
   - the transaction's serialized size is at most the `max_tx_bytes` of the requester's `Hello`.
2. To serve, the responder takes a serve slot and queues the answer on the data stream. When its writer reaches the answer, it frees the serve slot and reads the pool's latest snapshot. If the snapshot holds the exact transaction id, the writer sends `Tx`. Otherwise it sends `NotFound` on the state stream.
3. Otherwise the responder withdraws the announcement, if it is sent, and answers `NotFound` on the state stream at once. It takes no serve slot.

A responder MUST NOT send a body for an id that it did not announce on the session.
Reason: a peer cannot then probe the node's pool for transactions the node never announced to it.

### 5.4 Announcement withdrawal

A node withdraws a sent announcement when:

- the pool removes the transaction (section 6.1);
- the responder answers `NotFound` for it (section 5.3).

After a withdrawal the node answers `NotFound` to a `GetTxs` for the id until it announces the id again or restores a suspended announcement as sent (section 6.1).

### 5.5 Request deadline and give-up time

Each open request has a deadline and, once the deadline passes, a give-up time.

When a node sends a `GetTxs` at time `now`, it computes the deadline of every open request that has no give-up time yet:

```
transfer_ms  = (S + 524,288) × 1,000 / 100,000          (integer division)
deadline     = min(sent + 113.242 s, max(deadline, now + 8 s + transfer_ms))
```

- `S` is the sum of the announced sizes of all open requests of the session, the new one included.
- `sent` is the time the node sent the request.
- The new request starts with `deadline = now` before the computation.
- `113.242 s` is `8 s + (10,000,000 + 524,288) × 1,000 / 100,000 ms`: the deadline that covers the largest allowed outstanding bytes (section 6.2) at 100,000 B/s.

A deadline never moves earlier.

When deadlines pass, the node handles all requests whose deadline passed in one batch. A batch is every request whose deadline is at or before the time at which the session next handles an input or a timer:

1. It halves the session's window once for the batch, to at least 1.
2. For each request, it sets the give-up time to `deadline + (deadline − sent)`.
3. For each request that holds a pool slot, it gives the slot back, records the peer as a tried peer, and releases the claim without a retry delay, so another peer can fetch the id at once.
4. The request stays open. It still counts against the session's window and the peer's `serves`.

When a request reaches its give-up time, the session stalls (section 5.7).

### 5.6 Session end

When a session ends, the node:

1. gives back every pool slot the session holds, and records the peer as a tried peer for every id it was fetching;
2. releases the session's claims without a retry delay, and releases every member of its pending set;
3. keeps waiting for the verdicts of bodies the session already submitted, and counts them in the `in_flight` of the peer's sessions until they arrive (section 6.2);
4. keeps waiting for the pool's answers to the session's open slot requests, and counts them the same way;
5. passes the lead to the peer's next-oldest live session, if one exists.

A session that becomes the lead session moves its buffered announcements into the pending set, if it has received the peer's `Hello`, and announces every transaction its pool holds that is not in its skip set.

### 5.7 Stalls and parks

Transaction relay defines its own stall escalation.
It replaces the per-connection stall count of [02](02-handshake-sessions-and-regulation.md).

When a session stalls (section 3):

1. If the session is not a readmitted session and the park table has room, the node parks the service with the peer for 180 s. It ends the session. The connection and the other services on it keep running.
2. Otherwise the node closes the connection as a neutral close with cause `StallPolicy`.

A park is keyed by the peer key.
It applies to every connection with the peer and survives the close of a connection.
While a park lasts, the node ends every new session with the peer at once.
The first session that starts after the park ends is a readmitted session, and the node removes the park.
A later session is not readmitted. A readmitted session that ends without a stall leaves no stall record. The next session with the peer is not readmitted, so its stall parks the service again. A peer can therefore avoid the connection close by ending every readmitted session before it stalls. This departs from the stall-record rule of [00](00-architecture-and-registry.md) (state scope) and [02](02-handshake-sessions-and-regulation.md) (stalls); Appendix B, note 14, records it.

The park table holds at most 20,000 peers.
When it is full, the node drops ended parks.
If it is still full, the node closes the connection instead of parking.

## 6. Local policy

### 6.1 What to announce

A lead session announces an id when the pool admits the transaction, and announces the whole pool when the session gets the lead or when the pool turns on.

The session does not announce an id that:

- is in the skip set;
- is in the session's pending set, buffered announcements, open requests, slot requests or submitted bodies;
- belongs to a body from this peer whose verdict is still outstanding after an earlier session ended;
- is already announced or delayed.

A session announces an id only for the last change of that id in a batch of pool changes.

**Fan-out.** For a newly admitted id the session decides between announcing at once and delaying:

- The node ranks its lead sessions by round-trip time, lowest first, except that every fourth place (places 4, 8, 12, … counted from 1) goes to a session picked at random from the sessions not yet placed. Sessions without a round-trip time come last. The node ranks again every 30 s, and when a session starts or ends.
- The fan-out window for a transaction of `size` bytes is `window_full + (window_small − window_full) × (2,000,000 − s) / 1,990,000` with integer division, where `s` is `size` clamped to `10,000..=2,000,000`. With the defaults it falls from 16 sessions for transactions of at most 10,000 B to 4 sessions for 2,000,000 B. An unknown size gets `window_full`.
- A session whose rank, counted from 0, is below the fan-out window announces at once. Every other session delays the announcement by `advert_delay` (2 s). With `advert_delay = 0` every session announces at once.
- When a delayed announcement is due, the session announces it if the pool still holds the id and the session has not learned that the peer has it.
- When the session gets the lead and when the pool turns on, the session announces the whole pool at once, without fan-out or delay.

After a `NotFound` that the peer did not contradict with a later `Have` for the same id (section 5.2), the session reconsiders announcing the id, if the pool holds it and nothing in the list above blocks it. It announces at once if its rank is below the fan-out window. Otherwise it delays the announcement until `advert_delay` after the time it first read the id's admission while the request was open, or after the `NotFound` if it read none. A delay that has already passed announces at once.

**Frame building.** The session builds `Have` frames from its queue of announcements, oldest first:

1. It builds a frame only when the data stream's writer queue has more than 16 free places, and otherwise retries after 50 ms. It keeps 16 places for `Tx` answers.
2. It asks its sender byte bucket for `3 + 68 × n` bytes, where `n` is the number of queued ids up to 1,024. If the bucket cannot pay now, the session waits until it can. If an earlier paid `Have` is still unwritten, the session retries after 50 ms.
3. It takes up to 1,024 ids. It skips an id whose in-pool parent is a delayed announcement, or is queued with a known size and not taken earlier in the same frame. The node announces a parent before its child, so the peer's pool does not hold the child as an orphan.
4. It pays the actual payload length and queues the frame. The frame takes no room in the output share; the held-output count of section 3 covers it.

**Removal.** When the pool removes a transaction for a reason other than a chain reset, the session withdraws the announcement, removes a delayed announcement, and forgets the id's skip-set entry if the entry is older than the removal.

**Chain reset.** When the pool removes a transaction because the chain tip was reset, the session moves a sent announcement to its suspended announcements and removes a queued or delayed announcement.
A `GetTxs` for a suspended announcement gets `NotFound`.
When the pool admits the transaction again, the session restores the suspended announcement as sent and sends no new `Have`, unless the id is in the skip set or the peer has it pending, buffered, requested or submitted. In that case the session drops the suspended announcement.
The session drops a suspended announcement when the pool refuses the transaction, when the pool removes it for another reason, when the session answers `NotFound` for it, or when the session rebuilds its announcements from a snapshot that does not hold the id.
A session holds at most 24,000 suspended announcements, and drops the least recently recorded one beyond that.

**Snapshot rebuild.** When a session falls behind the pool's change log, it reads the latest snapshot instead.
It keeps sent, queued and delayed announcements only for ids the pool still holds. It restores as sent, without a new `Have`, each suspended announcement whose id the pool holds, unless the id is in the skip set or the peer has that id pending, buffered, requested or submitted. It drops every other suspended announcement. It then announces, by the fan-out rule, pooled ids it has not announced. The session does the same with its suspended announcements when the pool turns on.

### 6.2 Fetch scheduling and peer choice

**One fetch per id.** The node keeps one wanted entry per id across all sessions.
A session may fetch an id only after it takes the claim on the entry.
A claim lasts until the fetch ends, at the latest until the pool's verdict on the body.
A claim on a submitted body survives the end of the session that holds it.

**Claim conditions.** A session takes a claim only when all these hold:

- the session is the lead session, has received the peer's `Hello`, and the peer is not in a cooldown;
- the pool is on and has not stopped;
- the node-wide no-room backoff (section 6.4) lets the session through;
- `in_flight < window`, where `in_flight` counts the session's slot requests, open requests and submitted bodies, plus the peer's bodies and slot requests that ended sessions left outstanding.

**Claim order.** A session scans its pending set in order of the ready time `max(first_seen, retry_at, requeued_at)`, ties broken by the order in which the entry last joined the line.
It stops at the first entry whose ready time is in the future.
It skips ids with an open request or a slot request.
It stops when the entry's size would raise its outstanding bytes above 10,000,000 B; it does not skip ahead to a smaller entry.
Outstanding bytes are the announced sizes of open requests and slot requests.

**Tried peers.** A peer becomes a tried peer for an entry generation when it answers `NotFound`, misses a request deadline while the request holds a pool slot, ends a session during a fetch, or supplies a body that the pool rejects without deciding the id.
A session does not take an id from a tried peer's announcements until the entry ends.
Local causes (no room, a stopped pool, a local fault, a cancelled fetch) do not make a peer a tried peer.
An entry keeps at most 64 tried peers; beyond that the node drops the oldest tried peer that has no live session. It never drops a peer with a live session.

**Retry.** When a claim ends without a decision and the cause allows a retry, the entry's retry delay starts at 1 s and doubles up to 30 s, and the entry moves to the back of the line.
A release without retry moves the entry to the back of the line with no delay.

**Window.** A session's window starts at 5 and becomes `min(5, serves)` when the peer's `Hello` arrives.

| Event | Change |
|---|---|
| The pool admits a body while `in_flight ≥ window` (evaluated before removing this submission) | `window + 1`, at most the peer's `serves` |
| A verdict other than admitted, or a `NotFound` for a request that held a pool slot | `window − 1`, only while `window > 5` |
| One batch of passed deadlines | `window / 2` (integer division), at least 1 |

**Lead.** A peer can have several live sessions, one per connection.
Only the lead session announces and fetches.
A session without the lead sends its `Hello`, buffers announcements, and answers every `GetTxs` with `NotFound`, because it has announced nothing.
One peer therefore never holds two shares of the node's fetch bookkeeping.

### 6.3 Pending and wanted limits

**Buffered announcements.** A session without the lead, or without the peer's `Hello`, buffers up to 8,000 announced ids with their sizes.
It skips ids the pool holds, ids above 2,000,000 B and ids it already buffers.
Beyond 8,000 ids it counts and drops new ids without penalty.

**Pending set.** A lead session that has the peer's `Hello` takes each announced id into its pending set unless the id is pooled, above 2,000,000 B, already pending in the session, being fetched by the session, or announced by a tried peer of the current entry.
It admits an id only when the session's pending set has fewer than 8,000 members and one of these holds:

- the session's pending set has fewer than 256 members;
- the node-wide pending count is below 64,000;
- no session holds the id pending (the session is its first source) and the node-wide pending count is below 128,000.

The node-wide pending count is the sum of all sessions' pending sets.
With `S` live sessions it stays at most `128,000 + 256 × S`.
A dropped announcement never closes the connection or penalizes the peer.

**Skip set.** A session's skip set holds at most 24,000 ids.
Beyond that it drops the least recently recorded id.
The node computes skip-set keys as an 8-byte BLAKE2b hash with a random 8-byte key and the personalization `Zakura_TxShortId`, over the txid followed by the authorizing-data digest when there is one. A peer cannot choose ids that collide.

**Wanted entries.** A wanted entry exists only while some pending set references it or a session claims it.

### 6.4 No-room backoff

When the pool answers a slot request with no room, the node starts a node-wide backoff of 1 s.
After the backoff ends, the node lets exactly one session probe with one slot request.
If the probe also gets no room, the backoff doubles, up to 30 s. When the probe's slot request gets any other answer that is not a grant, the node frees the probe permit, and the next eligible session may probe.
Any sign of pool room ends the backoff: a granted slot, a slot given back, a reported failed fetch, or a verdict.
An entry released for no room keeps its place in line.

### 6.5 Cooldowns and bans

A rejected body carries a charge from the pool.
The node applies the charge to the supplier unless the supplier is an unconditional peer.

**Cooldown charge.** The node applies a cooldown only when the cooldown gate of [09](09-node-integration-and-dual-stack.md) (section "Mempool") passes for the height at which the pool decided.
It then records a strike:

1. If the peer is already in a cooldown, nothing changes.
2. If the peer's last cooldown ended at least 7,200 s ago, its strike count starts again from 0.
3. The strike count increases by 1, and the cooldown lasts `min(600 s × 2^(strikes − 1), 7,200 s)`: 600 s, 1,200 s, 2,400 s, 4,800 s, then 7,200 s.
4. A cooldown longer than 600 s closes every connection on which the peer has a session of this service: neutral close `RepeatedCooldown` (section 7.2).
5. A first cooldown keeps the connection open.

**Ban charge.** The node records a strike as in steps 1 to 3 and then sets the peer's cooldown to end 7,200 s from now. It closes every connection on which the peer has a session of this service: neutral close `Ban`. A full cooldown table (below) stops the record but not the close.

**Table limit.** The cooldown table holds at most 20,000 peers.
When it is full, the node drops entries whose cooldown ended at least 7,200 s ago.
It never drops a live or remembered cooldown.
If the table is still full, the node records nothing and closes every connection on which the peer has a session of this service: neutral close `CooldownsFull`.

**During a cooldown** the node:

- records the peer's announced ids in the skip set and takes none of them;
- claims nothing from the peer;
- drops the peer's arriving `Tx` frames unread (section 4.4);
- keeps announcing to the peer and serving its requests.

Cooldowns are keyed by the peer key and survive reconnects.

### 6.6 Pool interaction

The node uses the pool through these operations.

| Operation | When | Answers and the node's action |
|---|---|---|
| Request a pool slot, wait up to 73 s | Before each `GetTxs` | Granted: send `GetTxs`, unless the claim, the pool or a cooldown changed meanwhile (then give the slot back). Pooled: decide the entry if the pool holds the txid, else retry. Pending (another caller is fetching): retry after the retry delay, or at once when the pool logs a refusal for the id. Rejected: decide the entry if the rejection is cached, the pool is on and the tip has not changed, else retry. No room, or no answer in 73 s: start or extend the backoff (section 6.4). Inactive: retry. Stopped: stop all fetching for good. A grant whose cancellation already fired: give the slot back and release the claim without a retry delay. |
| Submit a body, wait up to 73 s for the verdict | After rule 9 of section 4.4 | The pool queues the body at once or answers no room. Admitted: decide the entry if the pool holds the exact id, else release. Rejected: decide the entry if the rejection is cached, the pool is on and the tip has not changed, else record a tried peer and retry; apply the charge. No room or local fault: retry; no verdict within 73 s counts as a local fault. Stopped: stop all fetching. Every verdict records the id in the skip sets of the supplier's sessions. |
| Report a failed fetch | After a `NotFound` for a request that held a pool slot | The pool frees the slot and logs a refusal for the id, which ends other sessions' waits for it. |
| Give back a slot | A deadline passes, a claim ends, or the session ends | The pool frees the slot. |
| Read the change log and snapshots | After every pool change | Drives announcements (section 6.1). A refusal in the log ends waits for that id. |

The pool cancels a granted slot when it no longer needs the body, for example when a block mines the transaction.
The session then gives the slot back and releases the claim without a retry delay; the request stays open until answered or given up.

The pool limits how many pool slots transaction relay holds at once ([09](09-node-integration-and-dual-stack.md)).

### 6.7 State scope

| State | Scope | Bound |
|---|---|---|
| Wanted entries, claims, tried peers, no-room backoff | Node | Entries exist only while referenced or claimed; 64 tried peers per entry (section 6.2) |
| Node-wide pending count | Node | `128,000 + 256 × S` |
| Cooldowns | Node, keyed by peer key | 20,000 peers |
| Parks | Node, keyed by peer key | 20,000 peers |
| Lead session per peer, fan-out ranking | Node | One per peer with a live session |
| Outstanding verdicts and slot requests of ended sessions | Node, keyed by peer key | Bounded by the peer's window |
| Sender byte bucket for `Have` | Connection; shared by every session on it | One per connection |
| Receiver byte bucket and `Hello` cadence bucket | Connection ([02](02-handshake-sessions-and-regulation.md)) | One per connection and row |
| Connection ownership | Connection; held 10 s after the last session ends | One per connection |
| `Hello` received, window, pending set, buffered announcements, open requests, serve slots, submitted bodies | Session | Sections 6.2 and 6.3 |
| Announcements (sent, queued, delayed, suspended), skip set | Session | Pool size; 24,000 suspended; 24,000 skip-set ids |

Connection ownership keeps the connection reported as in use by the service for 10 s after its last session ends, longer than the 8 s largest reopen backoff, so the discovery service does not close the connection between two sessions.

## 7. Closes

### 7.1 Fault rows

| Row | Trigger | Check point |
|---|---|---|
| `RELAY_CLOSE_3` | A payload of any message does not decode. | Section 4, rule 2 of each message. |
| `RELAY_CLOSE_4` | A second `Hello` on one session. | Section 4.1, rule 3. |
| `RELAY_CLOSE_5` | `Hello` with `serves` of 0 or above 16, or `max_tx_bytes` above 2,000,000. | Section 4.1, rule 4. |
| `RELAY_CLOSE_6` | `GetTxs` before the peer's `Hello` on the session. | Section 4.3, rule 3. |
| `RELAY_CLOSE_9` | `Tx` or `NotFound` without an open request for its id. | Section 4.4, rule 3; section 4.5, rule 3. |
| `RELAY_CLOSE_10` | `Tx` body length differs from the announced size. | Section 4.4, rule 6. |
| `RELAY_CLOSE_11` | The decoded transaction's id differs from the requested id. | Section 4.4, rule 8. |
| `RELAY_CLOSE_12` | The `Tx` body is not a valid transaction serialization, or has bytes after it. | Section 4.4, rule 7. |

Each fault closes the connection.
The transport rows `REG_CLOSE_1` to `REG_CLOSE_4` and `CONN_CLOSE_18` of [02](02-handshake-sessions-and-regulation.md) also apply to both streams.

### 7.2 Neutral closes

| Name | Trigger | Cause | Detail | What closes |
|---|---|---|---|---|
| `RequestedTwice` | `GetTxs` for an id that holds a serve slot. | `ResourceRefusal` | `tx-relay: id requested twice` | The connection |
| `TooManyRequests` | `GetTxs` while all serve slots that the node's `Hello` advertised are in use. | `ResourceRefusal` | `tx-relay: too many requests` | The connection |
| `Ban` | A body earned a ban charge. | `LocalCancellation` | `tx-relay: banned transaction` | Every connection with a session of the peer |
| `RepeatedCooldown` | A body earned a cooldown longer than 600 s. | `LocalCancellation` | `tx-relay: repeated cooldown` | Every connection with a session of the peer |
| `CooldownsFull` | A body earned a cooldown and the cooldown table is full. | `ResourceRefusal` | `tx-relay: cooldown table full` | Every connection with a session of the peer |
| `Unresponsive` | A request reached its give-up time in a readmitted session, or with a full park table. | `StallPolicy` | `tx-relay: unanswered request` | The connection |
| `StoppedReading` | A writer queue was full or a write timed out in a readmitted session, or with a full park table. | `StallPolicy` | `tx-relay: peer stopped reading` | The connection |

`Ban`, `RepeatedCooldown` and `CooldownsFull` are neutral because a conformant peer can relay a transaction it did not know was bad.

### 7.3 Conditions that never close

The node does not close the connection or penalize the peer for:

- `Have` entries beyond the limits of section 6.3, entries above 2,000,000 B, entries of size 0, or repeated entries;
- `Have` before `Hello`;
- a `Tx` for a request that no longer holds a pool slot, or from a peer in a cooldown;
- a `GetTxs` for an id the node did not announce, has withdrawn, or cannot send within the requester's `max_tx_bytes` (answered with `NotFound`);
- an empty `Hello` cadence bucket;
- a first cooldown;
- a stall in a session that is not a readmitted session while the park table has room (the node parks instead);
- any charge on a body from an unconditional peer.

## 8. Constants and configuration

| Name | Value | Meaning |
|---|---|---|
| `ZAKURA_CAP_TX_RELAY` | `1 << 11` | Capability bit ([00](00-architecture-and-registry.md)) |
| `TX_RELAY_DATA_KIND`, `TX_RELAY_STATE_KIND` | 9, 10; version 1 | Stream kinds ([00](00-architecture-and-registry.md)) |
| `MAX_TX_BYTES` | 2,000,000 B | Largest `Tx` body and largest `max_tx_bytes` |
| `MAX_HAVE_ENTRIES` | 1,024 | Most entries in one `Have` |
| `TX_ID_BYTES` | 64 B | Size of a `TxId` |
| `LEGACY_AUTH_DIGEST` | 32 bytes of `0xFF` | `auth_digest` of a transaction before v5 |
| `DATA_FRAME_CAP` | 2,004,096 B | Data stream frame cap |
| `STATE_FRAME_CAP` | 4,096 B | State stream frame cap |
| `TX_RELAY_DATA_BUDGET` | 4 MiB receive, 4 MiB output | Data stream shares (provisional) |
| `TX_RELAY_STATE_BUDGET` | 64 KiB receive, 64 KiB output | State stream shares (provisional) |
| `SESSION_HELD_OUTPUT_BYTES` | 2,143,366 B | Output that one connection holds outside its output shares |
| Queue depths | data 16 in / 4 out; state 64 in / 64 out | Transport queue depths per stream |
| `DATA_QUEUE`, `STATE_QUEUE` | 20, 64 items | Peer routine to writer queues |
| `HELLO` cadence | capacity 3, refill 300 s, send interval 600 s | `Hello` row |
| `HAVE_RATE` | 256,000 B/s; opening 544,000 B; sender allowance 524,288 B | `Have` byte rate (provisional) |
| `GET_TXS.max_in_flight`, `MAX_SERVES` | 16 | Most serve slots; largest `serves` |
| `INITIAL_WINDOW` | 5 | Starting window and window floor for decrements |
| `MAX_OUTSTANDING_BYTES` | 10,000,000 B | Outstanding-byte limit per session |
| `PENDING_PER_PEER` | 8,000 | Pending set and buffered announcements per session |
| `PENDING_CAP` | 64,000 | Node-wide pending admission threshold; twice this for a first source (provisional) |
| `PENDING_SHARE` | 256 | Pending members a session always may hold (provisional) |
| `KNOWN_CAP` | 24,000 | Skip set and suspended announcements per session |
| `TRIED_PER_ENTRY` | 64 | Tried peers per wanted entry (provisional) |
| `BASE_DEADLINE` | 8 s | Fixed part of a request deadline |
| `MIN_RATE` | 100,000 B/s | Assumed slowest transfer rate |
| `SENDER_ALLOWANCE` | 524,288 B | Bytes added to every deadline's transfer time |
| Longest deadline span | 113.242 s | `8 s + 105.242 s` |
| `RETRY_FIRST`, `RETRY_MAX` | 1 s, 30 s | Entry retry delay |
| `NO_ROOM_FIRST`, `NO_ROOM_MAX` | 1 s, 30 s | Node-wide no-room backoff |
| `RANK_INTERVAL` | 30 s | Fan-out ranking refresh |
| `RANDOM_EVERY` | 4 | Every fourth place is random |
| `SMALL_TX_BYTES` | 10,000 B | Size at which the fan-out window is largest |
| `HAVE_RETRY` | 50 ms | Retry after an unwritten `Have` or a full writer queue |
| `BASE_COOLDOWN`, `MAX_COOLDOWN` | 600 s, 7,200 s | First cooldown; longest cooldown and memory |
| `MAX_COOLDOWN_PEERS` | 20,000 | Cooldown table and park table, each |
| `PARK_COOLDOWN` | 180 s | Park after a stall |
| `REOPEN_GAP` | 10 s | Connection ownership after the last session |
| `POOL_ANSWER` | 73 s | Wait for a pool slot or a verdict |
| `RING_CAP` | 4,096 | Node-wide queue of changed wanted entries (provisional) |

Configuration keys in `[network.zakura.tx_relay]`:

| Key | Default | Rule |
|---|---|---|
| `enabled` | `true` | Section 1.1. Generated configuration files omit it, so the default applies. |
| `advert_delay` | `2 s` | Experimental. Delay for announcements outside the fan-out window. `0 s` announces to every session at once. Must not overflow the clock. |
| `advert_window_full_tx` | `4` | Experimental. `window_full`. Must be at least 1. |
| `advert_window_small_tx` | `16` | Experimental. `window_small`. Must be at least `advert_window_full_tx`. |

The service also reads `network.unconditional_peers` (section 6.5).

## 9. Invariants

1. A conformant peer never causes a `RELAY_CLOSE_*` fault close.
2. Each node's first frame on the state stream of a session is its `Hello`, and it sends no second `Hello` on that session.
3. A node never sends `GetTxs` on a session before it receives the peer's `Hello` there.
4. A session takes a claim only while `in_flight` is below its window. Its open requests and slot requests together never exceed the `serves` value of the peer's `Hello`, and its window never exceeds that `serves`. Open requests may exceed the window after a batch of passed deadlines halves it (section 5.5).
5. At most one session holds the claim on an id at any time.
6. A session's outstanding bytes never exceed 10,000,000 B.
7. Every request deadline is at most `sent + 113.242 s` and never moves earlier.
8. A responder holds at most 16 serve slots per session.
9. A responder sends a body only for an id it announced on that session, and only while its pool holds the exact transaction id.
10. A node submits to its pool only bodies that answer its own open requests, have the announced size, and hash to the requested transaction id.
11. A body from a peer in a cooldown never reaches the pool.
12. A session's pending set and buffered announcements each hold at most 8,000 ids, and the node-wide pending count stays at most `128,000 + 256 × S` for `S` live sessions.
13. A session's skip set and suspended announcements each hold at most 24,000 ids.
14. The cooldown table and the park table each hold at most 20,000 peers.
15. A first stall never closes the connection while the park table has room. Only a stall in a readmitted session, or with a full park table, closes it.
16. A node never announces an id to a peer that announced or supplied it while the id is in the session's skip set.

## Appendix A. Source map

Paths are under `crates/zakura-network/src/zakura/` unless stated.

| Section | Code |
|---|---|
| 1.1 | `crates/zakurad/src/commands/start.rs` (`transaction_relay_gap`, registration); `crates/zakurad/src/components/mempool/config.rs` (`Implementation::resolve`); `tx_relay.rs` (`tx_relay_service`, `tx_relay_service_id`) |
| 3 | `tx_relay/wire.rs` (`TX_RELAY_STREAMS`, `DATA_FRAME_CAP`, `STATE_FRAME_CAP`, `TX_RELAY_DATA_BUDGET`, `TX_RELAY_STATE_BUDGET`, `SESSION_HELD_OUTPUT_BYTES`); `tx_relay/service.rs` (`session_policy`, `DATA_QUEUE`, `STATE_QUEUE`); `transport/service.rs` (`Stream::PERSISTENT`); `peer_memory.rs`; `node_envelope.rs` |
| 4 | `tx_relay/wire.rs` (`TxRelayMessage`, `TxIdItem`, `TxBody`, `HaveEntry`, `HELLO`, `HAVE`, `HAVE_RATE`, `GET_TXS`, `TX`, `NOT_FOUND`, `tx_frame`); `wire_codec` (`List`, `compact_size`, `decode_frame`) |
| 4.1, 4.2 | `tx_relay/machine/session.rs` (`PeerMachine::hello`, `PeerMachine::have`) |
| 4.3, 5.3 | `tx_relay/machine/session.rs` (`get_txs`, `served`); `tx_relay/service.rs` (`spawn_writer`, `serve_body`, `exact`) |
| 4.4 | `tx_relay/machine/session.rs` (`tx_arrived`, `check_arrival`, `receive`); `tx_relay/service.rs` (`Routine::message`, blocking decode) |
| 4.5 | `tx_relay/machine/session.rs` (`not_found`) |
| 5.1, 5.6 | `tx_relay/service.rs` (`add_peer`, `Routine::open`, `Routine::finish`); `tx_relay/machine/session.rs` (`connect`, `open`, `end_session`); `tx_relay/machine/reactor.rs` (`connect`, `end`, `go`) |
| 5.5 | `tx_relay/machine/peer.rs` (`PeerState::send`, `max_span`); `tx_relay/machine/session.rs` (`expire`, `Timer::Deadline`, `Timer::GiveUp`) |
| 5.7 | `tx_relay/machine/session.rs` (`stalled`, `stopped_reading`); `tx_relay/machine/reactor.rs` (`admit`, `park`, `SessionAdmission`); `tx_relay/service.rs` (`Routine::run`, `OrderedStreamFailure::WriteTimeout`) |
| 6.1 | `tx_relay/machine/session.rs` (`read_log`, `rebuild`, `release_adverts`, `reconsider_advert`, `next_have`); `tx_relay/machine/peer.rs` (`Announced`, `Held`, `reset`, `unpark`, `parked`); `tx_relay/machine.rs` (`FanOut`); `tx_relay/machine/reactor.rs` (`rerank`, `rank`); `tx_relay/service.rs` (`flush_adverts`) |
| 6.2, 6.4 | `tx_relay/machine/session.rs` (`fill`, `next_claim`, `deliver`, `verdict`); `tx_relay/machine/wanted.rs` (`WantedIds`, `Entry`, `Backoff`, `admission`, `no_room`, `room`, `mark_tried`); `tx_relay/machine.rs` (`ready_key`, `file`) |
| 6.3 | `tx_relay/machine/session.rs` (`take_ids`); `tx_relay/machine/peer.rs` (`PendingSet`, `Known`); `tx_relay/machine.rs` (`PENDING_CAP`, `PENDING_SHARE`, `Shared::short`) |
| 6.5 | `tx_relay/machine.rs` (`Shared::apply_verdict`, `charge`); `tx_relay/machine/reactor.rs` (`record_invalid`, `ban`, `Cooldown`); `crates/zakurad/src/components/mempool/core/activation.rs` (`Currentness::may_cool`) |
| 6.6 | `crates/zakura-node-services/src/mempool/port.rs` (`PoolHandle::reserve_relayed`, `submit_now`, `fetch_failed`, `Reservation`, `Unreserved`, `Verdict`, `Charge`, `Change`, `RemovalReason`); `tx_relay/service.rs` (`POOL_ANSWER`, effect routing) |
| 6.7 | `tx_relay/service.rs` (`peer_key`, `open_have_bucket`, `Ownership`, `REOPEN_GAP`); `regulation/cadence.rs` (`ByteBucket`, `MeteredSender`) |
| 7 | `transport/close.rs` (`RELAY_CLOSE_*`); `tx_relay/service.rs` (`close_outcome`, `fault`); `tx_relay/machine.rs` (`Violation`, `CloseReason`) |
| 8 | `tx_relay/machine.rs` (constants); `tx_relay/machine/wanted.rs` (`RING_CAP`); `tx_relay/config.rs` |

Code names used for the terms of section 2: lead session is `go`; suspended announcements are `parked`; delayed announcements are `held`; buffered announcements are `waiting`; skip set is `known`; pool slot is `Reservation`; serve slot is `serving`.

## Appendix B. Implementation notes

1. **Fault stream kind.** `fault` tags every `RELAY_CLOSE_*` fault with stream kind 9, version 1, including faults found on the state stream (`RELAY_CLOSE_4`, `5`, `6`, and `9` for `NotFound`). This spec requires only the row; consumers of close records key on the row.
2. **Hello on a parked session.** When the node parks a peer, it still queues its `Hello` on each new session before it ends that session. Because the initiator reopens while the park lasts, a parked peer sees a session open and end at every reopen backoff, up to every 8 s, for 180 s. This spec allows the churn; a re-implementation may stop reopening while parked.
3. **Transport request and response checks unused.** The service declares `GetTxs` with `max_in_flight` 16 and `Tx` and `NotFound` as responses, but attaches no transport precheck and no commitment count. The machine enforces section 4.3 rules 3 to 5 and section 4.4 rule 3 instead. `REG_CLOSE_5` to `REG_CLOSE_9` cannot fire on these streams.
4. **`max_tx_bytes` of 0.** The receiver accepts it (section 4.1). No other rule depends on a lower bound.
5. **`Have` entries of size 0.** The receiver accepts and may fetch them. A `Tx` answer to such a request always closes with `RELAY_CLOSE_10`, because every body is at least 1 B.
6. **Second arrival check.** The peer routine runs section 4.4 rules 3 to 6 again after the blocking decode, judged at the arrival time, using the decoded size. A cooldown that another session started during decoding therefore drops the body.
7. **Predictable random places.** The fan-out ranking's random places come from a linear congruential generator (`random × 6,364,136,223,846,793,005 + 1,442,695,040,888,963,407`, index `(random >> 33) mod remaining`) that starts at 0 on every node start.
8. **Stale comment.** `Reactor::unsettled_count` says "How many of `peer`'s 5"; the window can grow to 16.
9. **Redundant match arm.** `WantedIds::admission` has two arms that both return `Closed`.
10. **Unordered pool answers.** No-room and grant answers from the pool are not ordered across sessions. The cost is at most one extra backoff pause or one extra probe.
11. **Tried-peer bound.** An entry can hold more than 64 tried peers when more than 64 of them have live sessions; the bound is `max(64, connected peers) + 1`.
12. **Budget check at configuration time.** The configuration-time peer memory check excludes the transaction relay shares ([02](02-handshake-sessions-and-regulation.md), implementation notes); the runtime budget includes them.
13. **Bookkeeping memory.** The configuration documentation estimates that pending-set bookkeeping can reach about 400 MiB with 92 peers that each announce a full pool. The constants marked provisional in section 8 may change.
14. **Stall record ends with the readmitted session.** The node removes a park when it readmits a session, and only that session remembers the earlier stall. The stall record is therefore session-scoped after readmission. This spec requires the behavior of section 5.7. A re-implementation that keeps the park record until a readmitted session survives a full stall period also interoperates.

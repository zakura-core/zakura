# 03 — Discovery specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/03](../../design/p2p/03-reactor-discovery.md).

## 1. Scope

Discovery is the service that lets nodes find each other.
It covers:

- the node record: a self-verifying, dual-signed statement of a node's addresses, services, network and protocol range;
- the transfer of node records (`Hello`, `GetPeers`, `Peers`) and of live service summaries (`GetServices`, `Services`) on stream kind 4;
- the book, which stores the records a node has learned, and the sampling rule that decides which records a node discloses;
- the end of discovery-only connections after one discovery round;
- outbound dialing: the bootstrap dialer and the candidate dialer.

Discovery relies on these documents:

- [01](01-quic-transport-and-identity.md) defines `NodeId`, the key list, key tags and key fingerprints, strict Ed25519 verification (section "Keys"), and how a node record's ML-DSA-65 signature is made and checked (section "Record signatures").
- [02](02-handshake-sessions-and-regulation.md) defines the frame header, the stream prelude, the wire primitives, the network code and chain ID of the control handshake, message roles, cadence, reservations, commitments, the session lifecycle, reopen backoff, the admission host and the `REG_CLOSE_*` rows.
- [00](00-architecture-and-registry.md) allocates capability bit 9, stream kind 4 and the discovery service IDs, and defines the stack-wide terms.
- [08](08-overlay-miner-mesh.md) defines the Miner Mesh gateway ranking that the preferred dial pass consumes.
- [09](09-node-integration-and-dual-stack.md) defines startup order, configuration migration and the legacy stack.

Discovery does not write to the legacy address book.
No reachability probing exists at this revision; [10](10-appendix-reserved-and-unmerged.md) describes the planned work.

## 2. Terms

Stack-wide terms are in the glossary of [00](00-architecture-and-registry.md), among them node record, seed, self-record, book, static candidate, discovery round, dial cycle, sole owner and discovery-only connection.

| Term | Definition |
|---|---|
| author | The node whose key list a node record carries. The author's `NodeId` derives from that key list. |
| sequence | A `u64le` counter in a node record. A higher sequence replaces a lower one from the same author. |
| entry | One record in the book with its metadata: source, confirmed addresses, dialed addresses, last seen, last dial attempt, last success, failure count and backoff times. |
| expired entry | A book entry whose record has `expires_at < now`. Unlike the freshness check of §4.2, this test allows no clock skew. Any other entry is unexpired. |
| first-party record | A node record that its author sent on its own connection, in `Hello`. |
| relayed record | A node record that a peer other than its author sent, in `Peers`. The sending peer is the record's relay. |
| confirmed address | An address of an entry that the local node has evidence for: the author's connection came from that IP, a local dial reached it, or configuration lists it. |
| epoch | A 600 s interval of Unix time: `floor(now / 600)`. |
| disclosure window | The run of book entries that one requester can receive in one epoch (§6.5). |
| live service summary | A short-lived, unsigned statement of a service's current state, sent in `Services` (§4.3). |
| query reservation table | The node-wide table of entries that discovery queries hold from their reservation until their answers settle (§6.1). |

## 3. Streams

Discovery uses one stream per session.

| Property | Value |
|---|---|
| Stream kind, version | 4, 2 |
| Capability bit | 9 (`1 << 9`) |
| Open mode | Initiator only. The initiator opens the stream; both sides then run the same discovery round. |
| Reopen | Yes. A session that ends without a connection close may reopen under the reopen rules of 02. |
| Stream mode | Persistent |
| Frame cap | 307,242 B (the largest `Peers` payload plus the 8 B frame header) |
| Message types | 1 to 5 (§4) |
| Queue depths | Transport default (02) |
| Write timeout | 10 s |
| Receive share per connection | 722,430 B: 42 × 9,601 B of `Hello`, one `GetPeers` of 8,470 B, one `GetServices` of 1,090 B, one `Peers` of 307,234 B and one `Services` of 2,394 B |
| Output share per connection | 619,288 B: two unsent answers of each request row at their largest, frame headers included |

Rows 1, 2 and 4 are paced by a cadence, so a receiver whose cadence bucket for one of them is empty pauses its reader until the next token instead of closing (02). Reservations bound rows 3 and 5.

| Type | Name | Payload bytes | Role |
|---:|---|---|---|
| 1 | `Hello` | 163..=9,601 | Announcement, cadence §8 |
| 2 | `GetPeers` | 6..=8,470 | Request, at most 1 in flight, cadence §8 |
| 3 | `Peers` | 2..=307,234 | Response to type 2, ends the exchange |
| 4 | `GetServices` | 2..=1,090 | Request, at most 1 in flight, cadence §8 |
| 5 | `Services` | 42..=2,394 | Response to type 4, ends the exchange |

The cadence of rows 1, 2 and 4 is: send interval 15 s, refill interval 7 s, capacity 42.
The capacity is `600 s / 15 s + 2`: the messages a sender can queue during the longest connection outage (02) plus two.

## 4. Messages

### 4.1 Shared encodings

Integers are little-endian.
`bool` is one byte, `0` or `1`; any other value is a decode error.
Every list in this document is a `List16` ([02](02-handshake-sessions-and-regulation.md), wire primitives), except the key list, whose count is one byte (01). A count above `MAX` is a decode error.
Every message, record body and summary payload must be consumed completely; trailing bytes are a decode error.

#### Service ID

A service ID is a `u16le` length `n` followed by `n` bytes.
`n` MUST be in `1..=32`; a decoder rejects `n > 32` before it reads the bytes.
Each byte MUST be below `0x80` (ASCII).
The encoded size is 3 to 34 B.
00 allocates the built-in service IDs.

#### Socket address

| Family byte | Total size | Layout after the family byte |
|---:|---:|---|
| `4` | 7 B | IPv4 address `[u8; 4]`, port `u16le` |
| `6` | 27 B | IPv6 address `[u8; 16]`, port `u16le`, flow info `u32le`, scope ID `u32le` |

Any other family byte is a decode error.
A future address family goes in the record's extension area, never in a new family byte.

### 4.2 Node record

Purpose: a node's signed statement about itself, which any node can verify without contacting the author.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `body_len` | `u32le` | 95..=9,533 |
| 4 | var | `body` | `[u8; body_len]` | Record body, below |
| 4 + `body_len` | 64 | `signature` | `[u8; 64]` | Ed25519 signature |

A record is 163 to 9,601 B.

Record body:

| Field | Type | Rule |
|---|---|---|
| `keys` | key list (01) | 35..=1,089 B. A decode failure, including a tag-1 entry that is not a valid Ed25519 point, is a decode error of the record. |
| `direct_addrs` | `List16<SocketAddr, 0, 8>` | |
| `services` | `List16<ServiceId, 0, 8>` | A decoder accepts duplicates. |
| `protocol_min` | `u16le` | |
| `protocol_max` | `u16le` | `protocol_min <= protocol_max`, else a decode error |
| `network` | `u32le` | A network code of the control handshake (02). An unknown code is a decode error. |
| `chain_id` | `[u8; 32]` | The chain ID of the control handshake (02) |
| `sequence` | `u64le` | |
| `expires_at` | `u64le` | Unix seconds |
| `extensions` | var | Every remaining body byte (below) |

The fixed fields after the three lists take 56 B. With the two list counts, the body holds 60 B beside the key list and the extension area.

#### Extension area

The extension area is a sequence of TLVs.
Each TLV is a type `u16le`, a length `u16le`, and that many value bytes.

```
extensions    = other TLVs | key TLV | signature TLV
key TLV       = type 1 | length 1,952 | ML-DSA-65 public key    (1,956 B)
signature TLV = type 2 | length 3,309 | ML-DSA-65 signature     (3,313 B)
```

Verification fails (§4.2 receiver rules) when:

1. the area is not whole TLVs;
2. the area has no type-1 TLV or no type-2 TLV;
3. type 1 or type 2 appears more than once;
4. the last two TLVs are not type 1 then type 2;
5. the type-1 length is not 1,952 or the type-2 length is not 3,309.

A TLV of any other type belongs to the author.
Every node keeps it byte for byte, relays it unchanged, and covers it with both signatures.
The area has room for 7,896 B of signature extensions beside the largest fields.
The ML-DSA-65 pair takes 5,269 B of it, so a record cannot carry a second post-quantum key and signature; replacing ML-DSA-65 in node records needs a protocol version change.

Because a valid dual-signed record carries at least a 69 B two-key list, 60 B of fixed body fields and 5,269 B of ML-DSA-65 TLVs, its signed body is at least 5,398 B and its full record is at least 5,466 B. A receiver MUST still enforce the structural minimum of 163 B in the header check before parsing keys or signatures.

#### Pre-image

`P = "zakura-node-record-v1" (21 ASCII bytes) || u16le(3) || body`.
`P_ml` is `P` without its last 3,313 B: the pre-image up to and including the key TLV.

Sender (author) rules:

1. The author MUST set `keys` to its own key list (01). The list MUST hold a tag-1 Ed25519 key and a tag-3 ML-DSA-65 key fingerprint.
2. The author MUST build the extension area as other TLVs, then the key TLV with its ML-DSA-65 public key.
3. The author MUST sign `P_ml` with its ML-DSA-65 key as 01, section "Record signatures", defines, and append the signature TLV.
4. The author MUST then sign the complete `P` with its Ed25519 key and put the result in `signature`.
5. The body with its signature TLV MUST NOT exceed 9,533 B.
6. The author SHOULD list only addresses that a receiver's address scope accepts (§6.10). A receiver drops a record with any address it would not dial.
7. The author MUST give every new record a sequence above every sequence it signed before. Receivers do not replace an unexpired stored record with a record of the same or a lower sequence (§6.4).
8. The author MUST set `expires_at` no later than `now + 86,400 s`.

Receiver rules: the author checks.
A receiver runs these checks on a relayed record, in this order.
§5.4 gives the order for a first-party record and the outcome of each check.

1. The key list lacks a tag-1 entry or a tag-3 entry → no supported key.
2. Strict Ed25519 verification (01) of `signature` over `P` with the tag-1 key fails → invalid signature.
3. The extension area breaks a rule above, or the signature TLV over `P_ml` with the key TLV's key fails the checks of 01, section "Record signatures" → invalid ML-DSA-65 signature.
4. `network` differs from the local network code → wrong network.
5. `chain_id` differs from the local chain ID → wrong chain.
6. `[protocol_min, protocol_max]` does not overlap the local protocol range → incompatible protocol.

Receiver rules: freshness.
These checks use the local clock and run after the author checks.

1. `expires_at + 300 < now` → expired.
2. `expires_at > now + 86,400 + 300` → far-future expiry.

A record identical byte for byte to one that already passed the author checks and is still stored needs no new signature verification.

### 4.3 Live service summaries

A summary travels in an envelope:

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | var | `service_id` | `ServiceId` | |
| var | 2 | `tag` | `u16le` | |
| var | 2 | `len` | `u16le` | `len <= 256` |
| var | `len` | `payload` | `[u8; len]` | |

An envelope is 7 to 294 B.

| Tag | Bound service ID | Payload |
|---:|---|---|
| 1 | `zakura.header_sync.v1` (retired) | Header-sync layout |
| 2 | `zakura.discovery.v1` | Discovery layout |
| 3 | `zakura.block_sync.v1` | Block-sync layout |
| 4 | `zakura.header_sync.v2` | Header-sync layout |

Receiver rules for an envelope:

1. A known tag with a `service_id` other than its bound ID → decode error.
2. A known tag whose payload breaks its layout, including trailing bytes → decode error.
3. An unknown tag → the receiver keeps the payload opaque.

Header-sync layout (46 or 50 B):

| Field | Type | Rule |
|---|---|---|
| `best_height` | `height` | |
| `best_hash` | `BlockHash` | |
| `finalized_height` | `u8` flag, then `height` if the flag is `1` | A flag other than `0` or `1` is a decode error |
| `serving_headers` | `bool` | |
| `inbound_free`, `inbound_max`, `outbound_free`, `outbound_max` | `u16le` each | |

Discovery layout (5 B): `peer_exchange_slots_free` `u16le`, `max_records_per_response` `u16le`, `expected_disconnect_after_exchange` `bool`.

Block-sync layout (50 B):

| Field | Type | Rule |
|---|---|---|
| `servable_low`, `servable_high` | `height` each | `servable_low <= servable_high` |
| `tip_hash` | `BlockHash` | |
| `free_slots` | `u16le` | |
| `max_blocks_per_response` | `u32le` | 1..=128 |
| `max_response_bytes` | `u32le` | 1..=33,554,432 (32 MiB) |

A summary has no signature.
Its authority is the connection it arrives on.

### 4.4 `Hello` (type 1, stream 4)

Purpose: carries the sender's current self-record.
Role: announcement with the discovery cadence.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | var | `record` | node record | 163..=9,601 B |

Sender rules:

1. A node MUST send its self-record in the first discovery round of each session.
2. A node MUST NOT send `Hello` again on a session unless its self-record changed since the last `Hello` it queued there.
3. A node MUST leave at least 15 s between two `Hello` messages on one session.

Receiver rules: see §5.4.

### 4.5 `GetPeers` (type 2, stream 4)

Purpose: asks the peer for node records.
Role: request, at most 1 in flight, with the discovery cadence.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 2 | `limit` | `u16le` | 1..=32 |
| 2 | var | `wanted` | `List16<ServiceId, 0, 8>` | No duplicates |
| var | var | `exclude` | `List16<[u8; 32], 0, 256>` | `NodeId`s in ascending byte order, no duplicates |

Sender rules (Zakura's choices; another implementation may choose other values within the rules above):

1. `limit` is 32.
2. `wanted` is empty.
3. `exclude` holds the local `NodeId`, the `NodeId`s of every registered peer, then the most recently seen book entries, up to 256 IDs, sorted ascending.

Receiver rules:

1. The payload fails decode, including `limit` outside 1..=32, a duplicate in `wanted`, or `exclude` out of order → close with `DISCO_CLOSE_8`.
2. More than 2 open `GetPeers` from the peer → close with `REG_CLOSE_5` (02).
3. Otherwise the receiver MUST answer with one `Peers`. On a local serving failure, the responder MUST still emit an empty `Peers` so the requester's reservation ends.

Example (`limit = 1`, no `wanted`, no `exclude`; complete frame with 8-byte header): `0200000006000000010000000000`.

The answer MUST hold at most `limit` records.
Each record MUST pass author checks 2 to 5 (§4.2) at the responder, and each record's author MUST be distinct. A record that fails author check 1 or 6 at the receiver is not a violation; the receiver drops it (§4.6).
A non-empty `wanted` asks only for records that list every wanted service ID.
The answer SHOULD NOT hold a record whose author is in `exclude`.
An empty `Peers` is a valid answer to any `GetPeers`.
§6.5 gives Zakura's selection rule.

### 4.6 `Peers` (type 3, stream 4)

Purpose: answers a `GetPeers` with node records.
Role: response to type 2; it ends the exchange.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | var | `records` | `List16<node record, 0, 32>` | No two records with equal key lists |

Sender rules:

1. The payload MUST NOT exceed `2 + limit × 9,601` B for the `limit` of the request it answers.
2. A node sends records byte for byte as their authors signed them.

Receiver rules, in check order:

1. On a session that has not ended, no live `GetPeers` → close with `REG_CLOSE_6`. The payload exceeds `2 + limit × 9,601` B → close with `REG_CLOSE_7` (02).
2. The payload fails decode, including a record that fails decode or two records with equal key lists → close with `DISCO_CLOSE_12`.
3. More records than the request's `limit` → close with `DISCO_CLOSE_13`.
4. The session is no longer current → drop the answer.
5. The receiver runs the author checks (§4.2) on every record that is not identical to a stored verified record. A record that fails with invalid signature, invalid ML-DSA-65 signature, wrong network or wrong chain → close with `DISCO_CLOSE_17`, and the receiver imports no record of the answer.
6. A record with no supported key or an incompatible protocol range → drop that record.
7. The receiver offers each remaining record to the book as a relayed record (§6.4). A record the book refuses is dropped without penalty.

### 4.7 `GetServices` (type 4, stream 4)

Purpose: asks the peer for its live service summaries.
Role: request, at most 1 in flight, with the discovery cadence.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | var | `wanted` | `List16<ServiceId, 0, 32>` | No duplicates. Empty asks for every summary. |

Sender rules:

1. Zakura sends `wanted` empty.

Receiver rules:

1. The payload fails decode → close with `DISCO_CLOSE_14`.
2. More than 2 open `GetServices` from the peer → close with `REG_CLOSE_5`.
3. Otherwise the receiver MUST answer with one `Services` that holds summaries only of wanted services. `Services` with no summaries is a valid answer to any `GetServices`, and on a local serving failure the responder MUST emit an empty `Services`.

### 4.8 `Services` (type 5, stream 4)

Purpose: answers a `GetServices` with the sender's live summaries.
Role: response to type 4; it ends the exchange.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 32 | `node_id` | `[u8; 32]` | The sender's `NodeId` |
| 32 | 8 | `expires_at` | `u64le` | Unix seconds |
| 40 | var | `summaries` | `List16<envelope, 0, 8>` | No two envelopes with equal `service_id` |

Sender rules:

1. `node_id` MUST be the sender's own `NodeId`.
2. The payload MUST NOT exceed `42 + k × 294` B, where `k` is 8 when the request's `wanted` is empty and `min(wanted count, 8)` otherwise.
3. Zakura sets `expires_at` to `now + 30 s`.

Receiver rules, in check order:

1. On a session that has not ended, no live `GetServices` → close with `REG_CLOSE_6`. The payload exceeds the cap in sender rule 2 → close with `REG_CLOSE_7`.
2. The payload fails decode, including an envelope rule of §4.3 or a duplicate `service_id` → close with `DISCO_CLOSE_14`.
3. A summary whose `service_id` the request did not want → close with `DISCO_CLOSE_15`.
4. The session is no longer current → drop the answer.
5. `node_id` differs from the peer's `NodeId` → close with `DISCO_CLOSE_16`.
6. Otherwise the receiver caches the summaries (§6.4).

## 5. Protocol

### 5.1 Session start

When the initiator opens stream 4, each side admits the session under its discovery peer limits (§6.2).
A side that refuses the session resets its stream with a neutral reset and keeps the connection.
The refusal counts as one failed session on that connection (§5.5).
Each admitted side starts the discovery round of §5.2 at once.
Both sides send all three messages; neither waits for the other's `Hello`.

The reader judges each frame in this order:

1. the header check of 02 (type, flags, payload length) and, for types 3 and 5, the reservation check before reading the payload;
2. after reading the payload, the discovery cadence check of 02 (parking the reader on exhaustion until the next token refills);
3. payload decode, which names the `DISCO_CLOSE_*` row of the type;
4. for types 3 and 5, the checks against the request;
5. the session check: when the session is no longer current, the reader drops the frame without handling it, and does not answer a request in it. Steps 1 to 4 still apply, and their closes still fire;
6. the type's handling (§4, §5.4).

After a session ends, its reader drops every answer before steps 3 and 4, and the reservation check of step 1 passes it without a charge.

### 5.2 Discovery round

A discovery round is these steps, in order:

1. If the self-record changed since the last `Hello` on this session, send `Hello`.
2. If no `GetPeers` is live or unsettled and the query pacing allows it (§6.6), reserve the answer and send `GetPeers`.
3. If no `GetServices` is live or unsettled, reserve the answer and send `GetServices`.

A node holds at most one live query of each kind per session.
A query stays live until its answer arrives, the session ends, or the node withdraws it before its first byte is written (a failed write, or the round budget of §5.3).
A query whose answer is still being decoded, verified or imported counts as unsettled.

### 5.3 Session state machine

Each session runs this state machine.
Times count from the start of the first discovery round. After a refresh, they count from the moment the refresh round finished sending.

| State | Event | Next state and action |
|---|---|---|
| Start | session admitted | Running: run a discovery round within the 8 s round budget |
| Running | the discovery round finished sending, including any query it skipped because the query reservation table was full | Waiting: wait for the discovery round to complete, at most 2 s and at most the rest of the budget |
| Running | the session is no longer current, or the stream is gone | End; count one failed session |
| Running | the 8 s budget passes | Withdraw unsent queries; Checking with "incomplete" |
| Waiting | the session is cancelled | End; count one failed session |
| Waiting | complete, or 2 s pass | Checking |
| Checking | session no longer current | End; count one failed session |
| Checking | current and complete | Reset the failure count; Owners |
| Checking | current and incomplete | Remember "late"; Owners |
| Owners | another service owns the connection | Refreshing |
| Owners | session no longer current | End (charge below) |
| Owners | discovery is sole owner | Settling |
| Refreshing | 15 s pass | Run a discovery round; Owners |
| Refreshing | the session is cancelled, or the discovery round fails | End (charge below) |
| Settling | answers settle, or the 8 s budget passes, or the session is cancelled | Mark the peer short-lived (§6.9); Closing |
| Closing | another service owns the connection | Refreshing |
| Closing | session no longer current | End (charge below) |
| Closing | discovery is sole owner | Retire discovery on the connection (§5.5), close the connection with a neutral close (§7.3), End |

In Owners and Closing, the rows apply in table order: when another service owns the connection, the session refreshes even if it is no longer current.

The discovery round is complete when the peer's `Hello` was handled, a `Peers` answering this session's `GetPeers` was imported, and a `Services` answering its `GetServices` was imported.
A `Hello` that §5.4 drops still counts as handled.

Charge on End without a close: a session marked "late" resets the failure count if it completed later, and counts one failed session if it never completed.
A session not marked "late" changes nothing.

In Settling, the initiator stops waiting once it has written every answer it owes, judged every frame it received, and imported its `Peers`.
The responder waits for the initiator's close or the budget, because its own writes can still sit in QUIC buffers.

The owner check in Closing is the last step before the close, with no wait between them.
A service that gains the connection before that check keeps it, and discovery returns to Refreshing.

On a connection that another service owns, discovery runs a discovery round every 15 s for the life of the session.

### 5.4 Handling `Hello`

The receiver of a decoded `Hello` on a current session runs these checks in order:

1. The record's author differs from the peer's `NodeId` → close with `DISCO_CLOSE_6`.
2. Wrong network, wrong chain or incompatible protocol (§4.2 checks 4 to 6) → close with `DISCO_CLOSE_7`.
3. If the record is identical to a stored verified record of this author, skip to step 6.
4. No supported key → drop.
5. Invalid signature or invalid ML-DSA-65 signature → close with `DISCO_CLOSE_7`.
6. Expired or far-future expiry → drop.
7. The receiver offers the record to the book as a first-party record (§6.4). A refusal drops the record from the book without penalty.

Reason: step 2 runs before signature verification so that a record for another network costs no signature work.
A consequence is that a `Hello` with both a wrong network and no supported key closes the connection, while the same record in `Peers` is dropped.

The receiver keeps an accepted first-party record as the peer's connected record (§6.4), even when the book refuses it only for its addresses.

### 5.5 Session failures and retirement

A node counts failed sessions per connection.
A completed session resets the count to zero.
At 2 failed sessions, the node retires discovery on that connection: it opens or accepts no further discovery session there.
The connection and its other services continue.
A discovery-only close also retires discovery on the connection.

Ending a session with a written but unanswered query resets the session's stream with a neutral code (02).
A node never closes a connection for an answer that arrives after its own session ended.

### 5.6 Timers

| Timer | Value | Start | On expiry |
|---|---|---|---|
| Initial wait | 2 s | Queries sent | Check the session (§5.3) |
| Round budget | 8 s | Start of the first discovery round, or the end of a refresh round's sending (§5.3) | Withdraw unsent queries, or end Settling |
| Refresh | 15 s | End of the owner check | Run a discovery round |
| Peer query interval while reserve holds | 60 s | Last `GetPeers` sent | Allow `GetPeers` (§6.6) |
| Live summary lifetime | at most 30 s | Arrival | Drop the summary |
| Short-lived cooldown | 60 s | Discovery-only round end | Allow a new candidate-dialer dial to the peer (§6.9) |

## 6. Local policy

### 6.1 State scope

| State | Scope | Bound |
|---|---|---|
| Book: entries, static candidates, relay counts, eviction and gateway indexes, sample snapshot | Node | 10,000 entries; static candidates do not count; 256 per relay |
| Connected records and live summaries | Node, one per registered peer | 8 summaries per peer |
| Admitted discovery sessions | Node | 256 inbound and 256 outbound |
| Self-record state and sequence | Node | |
| Verification slots | Node | `max(1, CPU cores / 4)` |
| Serving capacity | Node | §6.7 |
| Query reservation table | Node | 8,074 entries, shared by both query kinds: `2 × ceil(2 × 625,000,000 B / (307,242 B + 2,402 B))`, twice the bandwidth-delay product at 10 Gbit/s and 500 ms. Each query holds one entry from its reservation until its answer settles. When the table is full, the discovery round skips the query |
| Failed-session count and retirement | Connection | 2 failures |
| Cadence buckets | Connection (02) | |
| Live queries, unsettled answers, round progress, last `Hello` signature, last `GetPeers` time | Session | 1 query per kind |
| Bootstrap and candidate dialer state | Node | 32,768 `(NodeId, IP)` backoff entries |

### 6.2 Admission

A node admits a discovery session when the peer has no admitted session, or when the new session's `(connection, session)` pair is newer than the admitted one.
A new peer, or a peer that changes direction, needs a free slot in that direction; 256 inbound and 256 outbound slots exist by default.
A same-direction replacement keeps its slot.
The node opens a discovery session on a connection only while the direction has a free slot and discovery is not retired there.

### 6.3 Self-record authoring

The self-record lists:

- `direct_addrs`: none when the node has no listen address. Otherwise the listen address if it is not unspecified, the configured external IP with the listen port, and the addresses of any bootstrap entry that names this node. The node drops addresses outside its address scope (§6.10), sorts them, removes duplicates and keeps the first 8.
- `services`: the built-in service IDs `zakura.discovery.v1`, `zakura.block_sync.v1`, `zakura.header_sync.v2` and `zakura.service_discovery.v1`, plus the IDs that custom services provide, sorted and without duplicates. More than 8 is a startup error.
- `protocol_min`, `protocol_max`, `network` and `chain_id` from the control handshake configuration (02).
- `sequence`: `max(next sequence, wall clock in nanoseconds)`. The next sequence starts at `max(last stored sequence + 1, wall clock in nanoseconds)` and becomes `sequence + 1` after each record.
- `expires_at`: `now + 86,400 s`.
- No other extension TLVs.

The node re-signs lazily: when a discovery round needs the self-record and it expires within 600 s, the node signs a new one.
The node stores the new sequence in the sequence file before it publishes the record. It holds the discovery state lock from signing through publication, so the node never publishes a record with a lower sequence after a higher one ([00](00-architecture-and-registry.md), section "Implementation structure").

### 6.4 Book acceptance

The book accepts a record when every rule holds:

1. The author is not the local node.
2. The freshness checks of §4.2 pass.
3. The record has at most 8 addresses, at most 8 services and at most 9,601 B.
4. The record has at least one address, and the node's address scope (§6.10) accepts every address.
5. For a new entry from a relay that already holds 256 entries, the book first removes that relay's expired entries; if none expired, it refuses the record.
6. After insertion beyond 10,000 entries, the book evicts one entry (below). If it evicts the new entry, the insertion fails.

An update to an existing entry is never refused for the relay quota.
When the relay is full, the entry keeps its earlier source.
Every import adds the addresses it confirms (below), whatever the outcome in this table, except an ignored record.

Sequence replacement for an existing entry:

| Stored entry | Incoming sequence | Outcome |
|---|---|---|
| Unexpired | lower | Ignore the record |
| Unexpired | equal | Keep the stored record; keep the later `last_seen`; take the incoming source, except that a relay never replaces a first-party source |
| Unexpired | higher | Replace the record; keep confirmed and dialed addresses that the new record still lists |
| Expired | lower or equal | Replace the record; clear confirmed and dialed addresses |
| Expired | higher | Replace the record; keep confirmed and dialed addresses that the new record still lists |

When the book replaces the record, the entry takes the incoming source and sets `last_seen` to the import time, even when the stored source was the author. "Expired" in this table means an expired entry (§2).

Address confirmation:

- A first-party record confirms each listed address whose IP equals the connection's remote IP after both lose any IPv4-mapped form (`::ffff:a.b.c.d` becomes `a.b.c.d`); the port does not matter. The import check itself applies no other folding to the record's addresses, though the connection handler already normalized the connection's remote IP through the five transition-address folds of §6.10 before handing it to discovery.
- A successful local dial confirms the dialed address and records it as dialed, if the record lists it.
- A relayed record confirms nothing.
- A book-file entry restores its saved confirmed addresses (§6.8).

Eviction takes the first non-empty group. It never evicts a static candidate:

1. The expired entry with the earliest `expires_at`, then the lowest `NodeId`.
2. Among entries that never succeeded and have at least 3 dial failures: the most failures, then the oldest `last_seen`, then the lowest `NodeId`.
3. Unconfirmed before confirmed, then the oldest last success (none counts as 0), then the oldest `last_seen`, then the lowest `NodeId`.

Connected records and live summaries:

- The node keeps one connected record per registered peer, from its `Hello`, and drops it when the peer disconnects or the record expires. A `Hello` record becomes the peer's connected record when the stored connected record has expired or has a lower sequence, and the book either stored the record, already holds it, or refused it only for its addresses while it holds no unexpired entry for the author with a higher sequence, or with the same sequence and a different record. Any other refusal keeps the earlier connected record.
- It keeps at most 8 live summaries per registered peer. A new summary replaces one with the same service ID and tag; past 8, the oldest go.
- When `expires_at > now`, a summary's lifetime ends at `min(expires_at, now + 30 s)`. When `now − 300 s < expires_at <= now`, it ends at `now + 30 s`. When `expires_at + 300 <= now`, the node clears the peer's summaries.

### 6.5 Sampling

A `GetPeers` answer comes from the requester's disclosure window:

1. An entry is eligible when it is not the local node, is unexpired, has a confirmed address, and has only addresses that the node's address scope (§6.10) accepts. Static candidates are never eligible.
2. At the first request of each epoch, the node builds a snapshot: the eligible `NodeId`s, sorted, then shuffled with a local random generator.
3. Within an epoch, the snapshot never loses entries. When the book added an entry, confirmed an entry's first address or replaced a record since the last snapshot update, and the snapshot holds fewer than 32 IDs, the node appends new eligible IDs, sorted then shuffled, up to 32.
4. The window starts at `H(requester, epoch) mod snapshot length` and covers `min(32, snapshot length)` consecutive positions, wrapping at the end.
5. The node walks the window and keeps entries that are still in the book, still eligible, not excluded, and list every wanted service, up to `limit`.
6. The node shuffles the kept records and trims them to the longest prefix that fits 67,562 B.

`H` is BLAKE2b with an 8 B output, keyed by a 32 B random key that the node draws at start, with personalization `"ZkDiscWindowV1__"`.
Its input is the requester's `NodeId` followed by the epoch as `u64le`.
The node reads the output as a `u64le`.
Test vector: with key `32 × 0x07`, requester `NodeId` `3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29` and epoch `123`, `H(requester, 123) = 6598621294292466246`.

Reason: a requester sees at most 32 entries per epoch, wherever its window falls, so a requester with many identities still needs many epochs or many identities to scrape the book.

The 67,562 B cap fits 12 records of 5,630 B, the size of a record with one IPv4 address and seven services, and at least 7 records of the largest size. A default record of this release is smaller and also fits 12 times.

### 6.6 Query pacing

The node sends `GetPeers` in every discovery round, unless the peer query reserve holds and the last `GetPeers` on the session was less than 60 s ago.
The reserve holds when all of these were true at the candidate dialer's last dial cycle, at most 2 s ago:

- the node had at least `ordinary_outbound_target` registered peers, inbound or outbound, outside its preferred places;
- two book candidates were ready to dial, and the addresses of each fit the transport's room for one replacement connection;
- the registered peer set has not changed since;
- both candidates are still ready to dial when the discovery round builds its query.

The node sends `GetServices` in every discovery round.

### 6.7 Serving

Each request row has its own serving capacity:

| Limit | Value |
|---|---|
| Concurrent answer productions per node | 4 |
| Concurrent answer productions per peer | 1 |
| Unsent answers per peer | 2 |
| Unsent answers per node | `2 × (max connections + funded places)`: 204 at defaults |
| Unsent answer bytes per peer | 2 × the row's largest answer with header |

The node verifies record signatures outside the discovery state lock, in at most `max(1, CPU cores / 4)` concurrent tasks.
A verification holds its slot until the record is installed or dropped.
A record identical to a stored verified record skips verification.

### 6.8 Persistence

Book file:

- Path: `<cache_dir>/network/<network>.<NodeId>.zakura-discovery-book`. When the configuration disables the cache directory, the node neither reads nor writes a book file.
- Layout: magic `"ZKDBOOK\x01"` (8 B), then `List16<entry, 0, 256>`. Each entry is a node record, a source (`0`, or `1` then a 32 B `NodeId`), `last_seen` `u64le`, `last_dial_attempt` (`0`, or `1` then `u64le`), `last_success` (same), confirmed addresses `List16<SocketAddr, 0, 8>`, dialed addresses (same) and `failure_count` `u32le`.
- An entry is at most 10,100 B and the file at most 2,585,610 B.
- The node writes the file atomically every 300 s and at shutdown. It keeps unexpired entries with the most recent success first (none last), then the most recent `last_seen`, up to 256. It skips the write when no entry qualifies.
- At start, before dialing, the node reads at most the maximum file size plus one byte. An unreadable or undecodable file counts as empty. The node verifies every loaded record again and installs it through §6.4 with the saved source, `last_seen`, `last_dial_attempt`, `last_success` and `failure_count`. The saved confirmed and dialed addresses that the record lists become the entry's confirmed and dialed addresses. A loaded entry is never static (Appendix B note 10).

Sequence file:

- Path: `<identity_dir>/<network>.<NodeId>.zakura-discovery-sequence`.
- Content: the last authored sequence as decimal text.
- An unreadable or unparsable file counts as absent, and the wall clock sets the first sequence.

`<cache_dir>` is the directory that `network.cache_dir` names. `<identity_dir>` is the identity directory of [01](01-quic-transport-and-identity.md), section "Key file". `<network>` is the lowercase network name. `<NodeId>` is the local `NodeId` in 64 lowercase hexadecimal characters.

### 6.9 Dialing

#### Backoff in the book

A dial failure increments an entry's failure count.
A dial success sets the count to 0.
An entry with failure count `f > 0` is not ready until `min(60 s × 2^min(f − 1, 10), 3,600 s)` after its last dial attempt.
An ALPN mismatch counts as a failure and also blocks the entry for 600 s.
A short-lived mark blocks the entry for 60 s.

#### Bootstrap dialer

The bootstrap dialer dials seeds. The ordinary pass never dials a seed. The preferred pass can dial a seed that is also a ranked gateway ([08](08-overlay-miner-mesh.md)) (Appendix B note 4).
It groups configured seeds by `NodeId`, drops the local node, sorts them, and shuffles the order once. At startup, the node refuses to start if any remote seed's grouped dial addresses exceed the transport's dial reserve ([01](01-quic-transport-and-identity.md)).

- A node that finds its own `NodeId` among the seeds is a seed. It keeps a connection to every other seed and never releases them.
- Any other node dials seeds only while fewer than 2 distinct admission hosts back its outbound non-seed peers. It keeps at most 2 seed connections, taking seeds in rotating order.
- Once `clamp(R − 2, 2, 4)` such hosts have each kept a peer registered for 60 s, where `R` is the outbound reserve of `max_connections` (02, section "Connection slots, the outbound reserve and the dial reserve"; `R` is 23 and the threshold 4 at defaults), the node closes the seed connections that this dialer opened. A seed that holds a preferred place stays.
- A failed or ALPN-mismatched dial waits a per-seed backoff that starts at 1 s and doubles to 30 s; an ALPN mismatch waits at least 600 s. Each such failure switches the next dial between the configured addresses and the addresses of the seed's signed record. A local limit waits 1 s. A connection that lasted 60 s, or that this node released, resets the backoff. A seed connection that registers but ends within 60 s counts as a failed dial. The record address set holds the addresses of the book's records under the seed's configured and current `NodeId`; the node drops addresses from its end until the dial fits the dial reserve, and dials the configured addresses when the set is empty.

#### Candidate dialer

The candidate dialer runs a dial cycle at most once per second.
Each dial cycle runs the preferred pass, then the ordinary pass.

The preferred pass dials the gateways that [08](08-overlay-miner-mesh.md) ranks, and 08 describes it.
Discovery applies these rules to it:

- A gateway ID ([08](08-overlay-miner-mesh.md)) that matches more than one known node is not dialed.
- When a gateway's `NodeId` is below the local `NodeId`, the node waits 5 s before dialing it, so the lower node's own dial can arrive first.
- Preferred dials share the concurrent-dial limit, the per-host admission limit and the `(NodeId, IP)` backoff with ordinary dials, and take preferred places instead of ordinary connection slots.

The ordinary pass:

1. The pass may start `min(ordinary cap − ordinary peers, 4 − dials in flight)` dials, where the ordinary cap is `max connections − connection headroom` and ordinary peers are registered peers and dials outside the preferred places. The transport also limits the pass to `ordinary_outbound_target` ordinary outbound connections and to its free address slots, and it refuses a discovery dial that would take a slot of the dial reserve (01, section "QUIC connection slots and pending handshakes").
2. Candidates are book entries and static candidates that are not registered, not in flight, not seeds, not in the preferred set, and ready (not local; unexpired with all addresses usable, or static; and outside every backoff).
3. The pass orders candidates: entries that list a service the node seeks first; then static candidates; then the most recent success; then the fewest failures; then the most recent `last_seen`; then a random value (`NodeId` order for static candidates).
4. For each candidate, the dialer orders its addresses: dialed addresses, then confirmed addresses, then the rest, each group in record order. A static candidate's addresses are sorted (IPv4 before IPv6, then by IP, then by port) without duplicates, merged from every configuration entry of its `NodeId`. It takes the first address of each distinct canonical IP (§6.10) that is not in `(NodeId, IP)` backoff and that the per-host admission limit of [02](02-handshake-sessions-and-regulation.md) accepts. A candidate with no such address, or with more addresses than free address slots, is skipped.
5. A dial succeeds when the peer registers on the dial's own connection and stays 60 s. A registration that ends sooner is short-lived. A registration on another connection is "connected elsewhere".

`(NodeId, IP)` backoff: a failure or ALPN mismatch backs off every IP the attempt dialed for `min(60 s × 2^min(g − 1, 10), 3,600 s)` from the failure, where `g` counts the failed attempts of that `(NodeId, IP)` pair, this one included.
A success, short-lived registration or "connected elsewhere" clears the backoff only of the IP whose TLS handshake succeeded.
A local resource limit backs off nothing and delays the next dial cycle by 1 s.
The dialer keeps at most 32,768 backoff entries, evicting the earliest `retry_at`, and forgets an entry 3,600 s after its `retry_at`.
Reason: a signature proves control of a `NodeId`, not of its addresses, so keying backoff by IP alone would let throwaway identities back off a conformant node's IP.

Dial results update the book: success marks the entry and confirms the address; short-lived marks the cooldown; failure and ALPN mismatch count a failure; "connected elsewhere" and local limits change nothing.

### 6.10 Address scope

A node's **address scope** is the public scope on Mainnet, Testnet and configured networks, and the local scope on Regtest.

Before the public-scope check, the node folds an IPv6 address that embeds an IPv4 address into that IPv4 address: IPv4-mapped (`::ffff:0:0/96`), IPv4-compatible (`::/96` other than `::` and `::1`), 6to4 (`2002::/16`), Teredo (`2001::/32`, the inverted last 4 bytes) and NAT64 (`64:ff9b::/96`).

The public scope rejects port 0 and these addresses:

- IPv4: `0.0.0.0/8`, `127.0.0.0/8`, `224.0.0.0/4`, `255.255.255.255`, `169.254.0.0/16`, `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `100.64.0.0/10`, `192.0.0.0/24`, `192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`, `198.18.0.0/15` and `240.0.0.0/4`;
- IPv6: `::`, `::1`, `ff00::/8`, `fe80::/10`, `fc00::/7`, `fec0::/10`, `64:ff9b:1::/48` and `2001:db8::/32`.

The local scope accepts what the public scope accepts, plus IPv4 loopback and private addresses and IPv6 loopback and unique-local addresses, with a nonzero port.
The local scope unwraps only IPv4-mapped addresses for that addition.

A configured static address needs a nonzero port and, after the five transition-address folds above, must not be unspecified, multicast or broadcast.

## 7. Closes

### 7.1 Discovery fault rows

| Row | Trigger | Check point |
|---|---|---|
| `DISCO_CLOSE_5` | `Hello` payload fails decode | Decode |
| `DISCO_CLOSE_6` | `Hello` author differs from the peer's `NodeId` | §5.4 step 1 |
| `DISCO_CLOSE_7` | `Hello` with wrong network, wrong chain, incompatible protocol, invalid Ed25519 signature or invalid ML-DSA-65 signature | §5.4 steps 2 and 5 |
| `DISCO_CLOSE_8` | `GetPeers` payload fails decode | Decode |
| `DISCO_CLOSE_12` | `Peers` payload fails decode | Decode |
| `DISCO_CLOSE_13` | `Peers` with more records than its request's `limit` | After decode |
| `DISCO_CLOSE_14` | `GetServices` or `Services` payload fails decode | Decode |
| `DISCO_CLOSE_15` | `Services` with a summary its request did not want | After decode |
| `DISCO_CLOSE_16` | `Services` whose `node_id` differs from the peer's `NodeId` | Handling |
| `DISCO_CLOSE_17` | `Peers` with a record that has an invalid Ed25519 signature, an invalid ML-DSA-65 signature, a wrong network or a wrong chain | Handling, before any import |

The family has no rows 1 to 4 or 9 to 11; 00 forbids reusing a missing number.

### 7.2 Regulation rows that discovery triggers

02 defines these rows.
On stream 4 they fire as follows.

| Row | Discovery trigger |
|---|---|
| `REG_CLOSE_1` | A frame above its row's maximum (§3) or the 307,242 B frame cap |
| `REG_CLOSE_2` | A message type outside 1 to 5 |
| `REG_CLOSE_3` | Nonzero frame flags |
| `REG_CLOSE_4` | A payload below its row's minimum |
| `REG_CLOSE_5` | More than 2 open `GetPeers`, or more than 2 open `GetServices` |
| `REG_CLOSE_6` | `Peers` or `Services` without a live query |
| `REG_CLOSE_7` | `Peers` or `Services` above its query's byte cap |
| `REG_CLOSE_8`, `REG_CLOSE_9` | The general reservation rules of 02. `REG_CLOSE_8` also covers a second `Peers` or `Services` that arrives while the first answer to the same query waits unclaimed |

### 7.3 Neutral outcomes

| Outcome | Cause | Effect |
|---|---|---|
| `discovery_exchange_complete` | Local cancellation | Discovery-only connection closed after a complete discovery round |
| `discovery_exchange_timed_out` | Timeout | Discovery-only connection closed while its discovery round is incomplete |
| Refusal | Admission refused | Session stream reset; one failed session |
| Retirement | 2 failed sessions | No further discovery session on the connection |
| Query reset | Session ended with a written, unanswered query | Session stream reset; connection kept |
| Drop | §4.2 freshness, no supported key, relayed incompatible protocol, any book refusal | Record ignored |
| Paused reader | Cadence bucket empty | Reader waits for the next token |

Discovery keeps no ban list.
A peer whose connection closed may connect again under the rules of 01 and 02.

## 8. Constants and configuration

| Name | Value | Use |
|---|---|---|
| `ZAKURA_STREAM_DISCOVERY`, `ZAKURA_DISCOVERY_STREAM_VERSION` | 4, 2 | §3 |
| `ZAKURA_CAP_DISCOVERY` | `1 << 9` | §3 |
| `MSG_DISCOVERY_HELLO` … `MSG_DISCOVERY_SERVICES` | 1 … 5 | §3 |
| `SEND_INTERVAL` | 15 s | Cadence send interval; refresh interval |
| Cadence refill interval, capacity | 7 s, 42 | §3 |
| `ZAKURA_NODE_RECORD_SIG_DOMAIN` | `"zakura-node-record-v1"` | Pre-image |
| `ZAKURA_NODE_RECORD_FORMAT_VERSION` | 3 | Pre-image |
| Query reservation table | 8,074 entries | §6.1 |
| Verification slots | `max(1, CPU cores / 4)` | §6.1, §6.7 |
| `ML_DSA_RECORD_CONTEXT` | `"Zakura node record ML-DSA-65 v1"` | ML-DSA-65 context |
| `RECORD_EXTENSION_ML_DSA_65_KEY`, `_SIGNATURE` | 1, 2 | TLV types |
| ML-DSA-65 key, signature | 1,952 B, 3,309 B | TLV lengths |
| `RECORD_SIGNATURE_EXTENSION_BYTES` | 7,896 B | Extension room |
| `MAX_NODE_RECORD_BODY_BYTES`, `MAX_NODE_RECORD_BYTES` | 9,533 B, 9,601 B | §4.2 |
| `RECORD_BODY_MIN_BYTES`, `NODE_RECORD_MIN_BYTES` | 95 B, 163 B | §4.2 |
| `MAX_DIRECT_ADDRS_PER_RECORD`, `MAX_SERVICES_PER_RECORD` | 8, 8 | §4.2 |
| `MAX_ZAKURA_SERVICE_ID_BYTES` | 32 B | §4.1 |
| `MAX_DISCOVERY_RECORDS_PER_RESPONSE` | 32 | `GetPeers.limit`, `Peers` count |
| `MAX_GET_PEERS_WANTED_SERVICES`, `MAX_DISCOVERY_EXCLUDED_NODE_IDS` | 8, 256 | §4.5 |
| `MAX_GET_SERVICES_WANTED` | 32 | §4.7 |
| `MAX_SERVICE_SUMMARIES_PER_RESPONSE`, `MAX_SERVICE_SUMMARY_BYTES` | 8, 256 B | §4.3, §4.8 |
| Summary tags | 1 to 4 | §4.3 |
| `PEERS_MAX_BYTES`, `SERVED_PEERS_MAX_BYTES` | 307,234 B, 67,562 B | §4.6, §6.5 |
| `DEFAULT_DISCOVERY_RECORD_TTL`, `DEFAULT_DISCOVERY_MAX_RECORD_TTL` | 86,400 s, 86,400 s | §4.2, §6.3 |
| `DEFAULT_DISCOVERY_REFRESH_INTERVAL` | 600 s | Re-sign lead |
| `DEFAULT_DISCOVERY_CLOCK_SKEW_TOLERANCE` | 300 s | §4.2 |
| `DEFAULT_LIVE_SERVICE_SUMMARY_TTL` | 30 s | §4.8, §6.4 |
| `DISCOVERY_INITIAL_EXCHANGE_TIMEOUT` | 2 s | §5.3 |
| `DISCOVERY_ONLY_EXCHANGE_BUDGET` | 8 s | §5.3 |
| `HEALTHY_PEER_QUERY_INTERVAL`, `QUERY_RESERVE_VALIDITY`, `MIN_SPARE_DIAL_CANDIDATES` | 60 s, 2 s, 2 | §6.6 |
| `MAX_DISCOVERY_SESSION_FAILURES` | 2 | §5.5 |
| `DISCOVERY_DISCLOSURE_EPOCH` | 600 s | §6.5 |
| Disclosure window | 32 | §6.5 |
| `ZakuraDiscoveryBookLimits` | 10,000 records; 32 imports per answer; 8 addresses; 8 services; 9,601 B; 256 per relay | §6.4 |
| `HIGH_DIAL_FAILURE_COUNT` | 3 | §6.4 |
| `ServicePeerLimits` default | 256 inbound, 256 outbound | §6.2 |
| `MAX_PERSISTED_DISCOVERY_ENTRIES` | 256 | §6.8 |
| `MAX_BOOK_FILE_BYTES` | 2,585,610 B | §6.8 |
| `DISCOVERY_BOOK_SAVE_INTERVAL` | 300 s | §6.8 |
| `DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE`, `_MAX` | 60 s, 3,600 s | §6.9 |
| `ZAKURA_ALPN_MISMATCH_BACKOFF` | 600 s | §6.9 |
| `DEFAULT_MAX_CONCURRENT_DISCOVERY_DIALS` | 4 | §6.9 |
| `DEFAULT_DISCOVERY_CONNECTION_HEADROOM` | 4, or the number of remote seed `NodeId`s if larger | §6.9 |
| `ordinary_outbound_target` | `min(ordinary cap, max(floor(max connections / 4), headroom + 1))`: 23 at 92 connections | §6.6, §6.9 |
| `ZAKURA_DISCOVERY_DIAL_INTERVAL` | 1 s | §6.9 |
| `MAX_DIAL_BACKOFF_ENTRIES` | 32,768 | §6.9 |
| `BOOTSTRAP_DIAL_FLOOR`, `MAX_BOOTSTRAP_CONNECTIONS`, `BOOTSTRAP_RELEASE_HOSTS` | 2, 2, 4 | §6.9 |
| `ZAKURA_REDIAL_HEALTHY_CONNECTION` | 60 s | §6.9 |
| `DEFAULT_ZAKURA_REDIAL_INITIAL_BACKOFF`, `_MAX_BACKOFF` | 1 s, 30 s | §6.9 |
| `MUTUAL_DIAL_GRACE` | 5 s | §6.9 |
| Serving limits | 4 per node, 1 per peer, 2 unsent per peer | §6.7 |

The node's configuration sets `max_connections`, the listen and external addresses, the seeds (`bootstrap_peers`), the custom services and the cache and identity directories.
No discovery constant above is a configuration key.

## 9. Invariants

1. Every record that a node sends in `Peers` passed the author checks at that node and was stored with a confirmed address.
2. A node never sends a record of its own book that is a static candidate.
3. A `Peers` answer from Zakura holds at most `limit` records and at most 67,562 B.
4. A requester receives at most 32 distinct entries from one responder per epoch, whatever its `exclude` and `wanted` lists.
5. A node imports no record of a `Peers` answer that contains a record failing with a close verdict.
6. A relayed record never confirms an address.
7. Each session holds at most one live or unsettled query of each kind.
8. Each answer claims one live query and ends it. A second answer to the same query closes the connection: with `REG_CLOSE_8` while the first answer waits unclaimed, and with `REG_CLOSE_6` after the first answer was claimed.
9. A node closes a discovery-only connection only right after it found discovery to be the sole owner, with no wait between that check and the close.
10. Two failed sessions on one connection retire discovery on it; a completed session resets the count.
11. The self-record sequence never decreases across restarts while the sequence file is writable.
12. The book holds at most 10,000 entries, not counting static candidates, and each relay is the source of at most 256.
13. The candidate dialer holds at most 32,768 backoff entries and at most 4 dials in flight.

## Appendix A. Source map

Paths are under `crates/zakura-network/src/zakura/` unless noted.

| Section | Code |
|---|---|
| §3 Streams | `discovery/service.rs` (`DISCOVERY_SERVICE_STREAMS`, `DISCOVERY_BUDGET`), `discovery/wire.rs` (`RULES`, `CADENCE`, `SEND_INTERVAL`), `transport/message_rule.rs` (`Cadence::min_capacity`), `transport/message_rule/budget.rs` (`receive_bound`) |
| §4.1 Encodings | `discovery/wire.rs` (`read_count`, `read_service_id`, socket address codec), `discovery/protocol.rs` (`validate_service_id`) |
| §4.2 Node record | `discovery/wire.rs` (record codec), `discovery/protocol.rs` (`ZakuraNodeRecordBody::encode_for_signature`, `sign_with_randomness`, `verify_authentic`, `validate_record_context`, `validate_record_expiry`), `discovery/record_signature.rs`, `discovery/verified.rs`, `crates/zakura-quic/src/{key_list.rs, key.rs, credential.rs, composite.rs}` |
| §4.3 Summaries | `discovery/wire.rs` (`check_envelope`), `discovery/protocol.rs` (`summary_tag_service`, summary codecs) |
| §4.4–4.8 Messages | `discovery/wire.rs`, `discovery/pipe.rs` (`decode_row`), `discovery/requester.rs` (`Asked::check`, `QueriesPrecheck`), `discovery/serving.rs` (`PeerSampler`, `ServiceReporter`) |
| §5 Protocol | `discovery/service.rs` (`add_peer`, `read_frame`, `handle_message`, `handle_hello`, `DiscoverySessionStates`), `discovery/peer.rs` (`PeerIO`), `discovery/peer/state.rs` (`PeerState`), `discovery/requester.rs` (`Queries`), `regulation/writer_fence.rs`, `discovery/state.rs` (`SessionRecordError::close_row`), `discovery/protocol.rs` (`hello_verdict`, `relay_verdict`, `verify_connected_peer_record`, `import_relayed_batch`) |
| §6.1 State scope | `discovery/requester.rs` (`reservation_pool`), `discovery/protocol.rs` (`record_verify_slots`) |
| §6.2 Admission | `discovery/state.rs` (`admit_session`), `zakura.rs` (`ServicePeerLimits`) |
| §6.3 Authoring | `discovery/state.rs` (`LocalRecordState`), `discovery/runtime.rs` (`build_discovery_handle`, `default_advertised_services`), `handler.rs` (`discovery_direct_addrs`, `provided_services_with_custom`), `discovery/protocol.rs` (`current_self_record_for_gossip_at`) |
| §6.4 Book | `discovery/protocol.rs` (`ZakuraDiscoveryBook::install_record`, `update_existing_entry`, `import_metadata`), `discovery/protocol/eviction.rs`, `discovery/state.rs` (`install_connected_peer_record`, `receive_live_summaries`, `effective_live_summary_expiry`) |
| §6.5 Sampling | `discovery/protocol.rs` (`sample_peers_with_rng`, `refresh_sample_snapshot`, `DisclosureKey`, `is_sample_eligible`), `discovery/wire.rs` (`records_within`, `served_peers_cap`) |
| §6.6 Pacing | `discovery/protocol.rs` (`next_peer_query`, `update_peer_query_reserve`), `discovery/state.rs` (`peer_sample_exclusions`) |
| §6.7 Serving | `discovery/serving.rs` |
| §6.8 Persistence | `discovery/book_file.rs`, `discovery/sequence_file.rs`, `discovery/wire.rs` (book file codec), `config/cache_dir.rs` (paths, under `crates/zakura-network/src/`) |
| §6.9 Dialing | `discovery/bootstrap.rs`, `discovery/dialer.rs`, `discovery/candidate_dialer.rs`, `discovery/candidate_dialer/state.rs`, `discovery/candidate_dialer/preferred.rs`, `discovery/protocol.rs` (`admit_dial_candidates`, `dial_candidate_sort_key`, `dial_backoff_secs`, `discovery_outbound_target`, `discovery_dial_slot_limit`), `handler.rs` (`discovery_dial_permits`), `transport/handshake_counts.rs` (`inbound_share`) |
| §6.10 Address scope | `discovery/protocol.rs` (`AddressScope`, `is_discovery_dialable_addr`, `is_local_network_addr`), `ip.rs` (`canonical_ip`, `admission_host`) |
| §7 Closes | `transport/close.rs` (`DISCO_CLOSE_*`, `REG_CLOSE_*`), `regulation/reservations.rs` (`ClaimRefused::close_row`) |

`discovery/redial.rs` supervises maintained dials and legacy-to-Zakura upgrade dials; 09 covers those uses.
`retired_seed_node_ids.rs` rewrites old seed IDs in configuration; 09 covers it.

## Appendix B. Implementation notes

1. **Inert live summaries.** The node requests and caches live summaries every 15 s, but no component reads the cache at this revision. Connected records are used, to skip repeat verification. This spec requires the wire behavior of §4.7 and §4.8 regardless.
2. **Hard-coded summary fields.** The header-sync summary always sends `finalized_height` absent and `serving_headers` true. The discovery summary always sends `expected_disconnect_after_exchange` true, although discovery closes only discovery-only connections, and sends `max_records_per_response` 32, although served answers carry at most 12 records of 5,630 B (§6.5).
3. **Unreachable checks.** The record bounds check on `Hello` (addresses, services, protocol order) can never fail, because decode enforces the same bounds. The `MalformedNodeId` error is never produced. Both would map to `DISCO_CLOSE_5`.
4. **Static candidates sort before signed records** in the ordinary pass, although the code comment on the sort key says the reverse. The order has no effect at this revision: every static candidate is a seed, and the ordinary pass skips seeds. The preferred pass does not skip seeds, so a seed that is also a ranked gateway ([08](08-overlay-miner-mesh.md)) can be dialed there.
5. **`DEFAULT_DISCOVERY_REFRESH_INTERVAL`** is documented in code as the minimum interval between discovery refreshes; it is the self-record re-sign lead.
6. **Superseded sessions drop requests.** A `GetPeers` or `GetServices` that arrives after its session stopped being current gets no answer (§5.1). The session ends at its next current-session check, at most one 15 s refresh later. The stream reset then ends the requester's query, so the query does not hang. This spec allows the drop. A requester MUST NOT treat the missing answer as a fault.
7. **Output share over-reserves.** The output share reserves two 307,242 B `Peers` answers per peer, although served answers stop at 67,562 B.
8. **Addressless self-records.** A node that listens on an unspecified address without a configured external address, and that no bootstrap entry names, publishes a record without addresses. Other nodes then refuse its record for their books.
9. **Self-record lock.** The node holds the discovery state lock across the sequence file write when it re-signs. This spec requires the hold ([00](00-architecture-and-registry.md), section "Implementation structure"). The write happens about once per 23 h 50 min, plus once at start.
10. **Unused static-record path.** The book can import a trusted static record (`import_static_record`), which confirms all its addresses and checks them only as configured addresses. No production code calls it; static candidates carry no signed record.

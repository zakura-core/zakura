# Zakura peer message regulation: specification

> **Status: first draft.** This specification defines the rules introduced by
> the [peer message regulation design](../design/peer-message-regulation.md). It covers the 19 native
> application messages in discovery, header sync, block sync, and transaction relay.

## Regulation model

### Throughput and scope

Message regulation MUST preserve high throughput while the node's memory budget covers the work's
demand. Implementations SHOULD rely on QUIC flow control, congestion control, and the protections
in this specification. Implementations MUST bound message size, decoded allocations, active work,
retained results, buffered bytes, and response authorization. They MUST apply node-wide resource
bounds as well as per-peer bounds, and one node-wide memory budget (`[memory]`) MUST fund them.

When the budget is smaller than the work's demand, a local memory limit MAY delay new requests,
delay serving output, hold a send window below `2 × cwnd`, or refuse a connection or session. That
bounds the budget's ledger at the cost of a peer's throughput. The budget's non-P2P base and
allocator overhead are measured, not bounded, so the process's total resident memory is a target. A local memory limit MUST NOT count as a
peer violation or cause a penalty. Reserved consumers (control, tip propagation and the consensus
commit window) MUST NOT wait behind bulk demand. With BPv1 on, tip propagation's reserve MUST cover
every byte BPv1 retains for its concurrent blocks.

This specification does not require application-level byte-rate buckets, response-byte charges,
refunds, or serving-rate refill timers. A future rate limit requires a measured resource cost that
the existing bounds cannot control. Cadence remains required for announcements and discovery
requests because those messages serve infrequent metadata exchanges.

Message prioritization and peer-slot selection remain separate work. A conformant peer can request
blocks continuously. Per-peer limits cannot prevent an attacker from creating more identities.
Connection admission MUST bound aggregate connection state. Resource admission MUST bound aggregate
active work and memory without depending on future prioritization. Prioritization can later choose
which eligible peers receive service within those bounds.

### Roles and results

| Role | Required bounds |
| --- | --- |
| Announcement | Frame and allocation bounds; protocol cadence |
| Metered announcement | Frame and allocation bounds; a per-connection byte rate |
| Request | Bounded execution and output capacity; message-specific limits and cadence where declared |
| Response | Frame and allocation bounds; a receiver-created one-shot, range, or subscription reservation |

The message rules below describe observable behavior. They do not require a declaration builder,
one handler function per message, or a particular filter API.

| Result | Meaning |
| --- | --- |
| `Continue` | The handler may process the message. |
| `Drop` | The message is legal but cannot change accepted state. |
| `Disconnect` | The sender violated a protocol obligation. |
| `LocalFault` | The receiver failed to complete accepted work. |

Capacity waiting belongs to the receive or serving loop. It need not produce an admission verdict.
Local capacity exhaustion MUST NOT constitute a peer violation. After an ordinary local failure,
the receiver MUST release resources whose work has ended and return affected work to its scheduler.
It MUST NOT restore a consumed response reservation. It MUST keep the connection open if its
protocol state remains usable. A receiver defect MUST NOT count as a peer violation or ban reason.
Universal panic recovery is separate runtime work.

The implementation MUST apply checks before the work that they bound:

```text
frame -> cadence where declared -> reservation precheck -> bounded decode
      -> reservation match -> required stateless verification -> handler policy
```

A reservation precheck MUST establish request-selected allocation bounds before allocation.
A fixed-prefix read MUST NOT allocate from an unchecked peer-declared value. Exact reservation
matching MUST precede expensive verification. Execution and buffer capacity MUST bound decoding,
verification, and response production before each resource commitment occurs.

### Common requirements

1. Every supported message kind MUST have explicit payload and decoded-allocation bounds,
   validation, handling, and tests. Bounds MAY depend on a checked fixed prefix, a protocol limit,
   and a live reservation. Tests MUST cover all supported kinds without requiring a new common
   declaration or reference-model framework.
2. Each peer's protocol state MUST have a receiver-configured capacity and defined behavior at
   capacity. Peer-provided keys and counts MUST NOT increase that capacity. Aggregate state across
   admitted connections MUST fit node-wide resource bounds.
3. Every enforced inbound rule MUST have a matching outbound obligation. Local scheduling,
   finality, reorganization, work reassignment, and read pauses MUST NOT create a peer violation.
4. Diagnostics MUST identify protocol violations and local failures while bounding logging work
   and retained output. Implementations MAY sample or aggregate diagnostics. Complete decision
   traces MAY be enabled for tests and debugging; no particular file or trace schema is required.
5. One peer's blocked work MUST NOT hold a shared lock or writer that prevents another peer from
   progressing. Implementations MUST bound the work performed before yielding shared execution.
6. Each response path MUST bound queued unsent bytes. Reaching that bound MUST stop new response
   production for that peer. Decoded objects, storage results, application queues, and transport
   buffers MUST all fit their resource bounds.

Transport framing MUST bound incomplete-frame retention. A transport progress deadline MUST NOT
classify the receiver's intentional read pause as sender misconduct. The concrete stream layout
is separate design work, but it MUST satisfy the progress requirements under Capacity admission.

## Safe filters

### Frame

Frame validates `(stream_kind, stream_version, message_type, flags, payload_len)` without reading
the payload. A payload cap excludes the frame header, stream framing, and transport encryption
overhead.

- The Frame filter MUST require `flags == 0`.
- The Frame filter MUST require `message_type` to appear in the allowlist for the stream kind and
  version.
- The Frame filter MUST reject `payload_len` above the applicable payload cap before allocating a
  payload buffer. Each message's absolute cap MUST equal the codec's maximum encoded payload size
  for that message and network.
- The frame header MUST carry the message discriminator. A payload copy MAY exist only when the
  codec verifies that both copies match.
- A Frame failure MUST return `Disconnect`.

### Decode

Decode converts a bounded payload into one canonical message.

- Decode MUST return a result without panicking for every bounded payload and consume every valid
  payload exactly.
- Decode MUST reject trailing bytes, unknown flags, reserved bits, non-canonical values, and values
  outside their declared ranges. It MUST NOT clamp invalid values.
- Decode MUST bound every allocation before it occurs. A collection allocation MUST NOT exceed the
  smallest of its declared count, protocol limit, and
  `remaining_bytes / minimum_item_size`.
- The decoder MUST expose requested-allocation and retained decoded-state bounds to tests. A payload
  cap MUST NOT serve as an allocation bound.
- A live reservation MUST supply request-selected response bounds.
- A Decode failure MUST return `Disconnect`.

### Verify

Verify performs checks that need no chain state or mutable service state.

- Verify MUST run before the handler without I/O, locks, or shared mutable state.
- Implementations SHOULD reuse existing validators. Every ingress path MUST perform the required
  checks before the state or resource commitment they protect. This does not require one call site.
- A Verify failure MUST return `Disconnect`.
- The handler MUST perform contextual checks and return `Disconnect` for a message-caused failure.
  It MUST return `LocalFault` or retry for a failure caused by local state or capacity.

## Authorized filter

### Reservation

A reservation is the requester's local authorization for an expected response. It keeps that
response admissible even when the scheduler no longer wants the work.

- The requester MUST create the reservation before sending the request. The reservation MUST
  identify and bound the authorized response.
- Each response MUST match and consume one live reservation or one unconsumed part of a bounded
  range reservation. A missing, duplicate, or mismatched reservation MUST return `Disconnect`.
- A local work deadline MAY reassign the work. It MUST NOT change or remove the reservation. The
  requester MAY close an unproductive connection under local liveness policy without treating slow
  progress alone as a protocol violation. The reservation MUST remain live until the exchange
  completes or the connection ends.
- Reservation state MUST remain within the requester's inflight limit.

A subscription turns one request into a bounded response stream. The publisher can push follow-on
work without a new request for each response. The subscriber controls the stream with object and
byte credit. Each response spends that credit. An acknowledgement advances the accepted cursor. A
later grant renews the credit from that cursor. Closing the subscription stops future responses.
The subscriber still admits responses that it already authorized.

- The subscriber MUST add each credit grant to its local reservation before sending the update that
  carries the grant. Each response MUST consume its object and byte credit before the subscriber's
  handler starts.
- The subscriber MUST acknowledge only progress accepted by its handler. The publisher MUST retain
  bounded sent-response state. It MUST validate each update sequence and acknowledgement against
  that state before it applies added credit.
- A subscriber that stops wanting the work MUST stop granting credit. It MAY close the subscription.
  It MUST NOT revoke existing credit. After a close update, the publisher MUST stop producing new
  responses. The subscriber MUST keep its local reservation live through the terminal response.
- A subscriber MAY use local progress tracking to select another peer or close an unproductive
  connection. This specification imposes no mandatory push deadline. An idle subscription MUST NOT
  require a terminal response merely because no new header is available.

A matched response MUST reach its handler despite work reassignment, a competing response, or a
change in local interest. The receiver MAY stop issuing requests or granting credit for future work.

## Handler policy

Handlers MUST preserve sequence, expiry, empty-response, and chain-selection semantics. They MAY
discard obsolete data or suppress redundant scheduling after the applicable cadence or reservation
check. An unchanged or expired legal message MUST NOT become a protocol violation. A matched
response MUST still consume its reservation and reach its handler.

Implementations SHOULD keep cheap no-op checks where they avoid work. They need not maintain a
separate lock-free relevance snapshot. A changed metadata field alone does not require expensive
target selection or scheduling. Cadence limits frequency independently of usefulness.

## Cadence

Cadence uses a bounded monotonic message-count bucket per `(peer, message_type)` where declared.
The message rules state candidate burst capacities, refill rates, and matching sender intervals.
Cadence MUST run before expensive verification, sampling, or handler work. Stale, expired, and
unchanged messages MUST count toward cadence.

- The sender MUST obey the declared minimum interval, including across configurable refreshes.
  It MAY send one initial message where the message rules permit it.
- Receiver capacity MUST tolerate the allowed initial send, jitter, coalescing, and buffered
  arrivals after transport stalls or intentional read pauses.
- A sender rate below half the receiver refill rate does not by itself prove burst tolerance.
  Before enforcing exhaustion as `Disconnect`, the implementation MUST establish that its buffer
  and timing policy cannot reject a conformant sender. An ambiguous buffered burst MUST NOT count
  as a peer violation. Capacity admission MUST still bound its processing.
- Implementations MUST validate candidate cadence values with the tests under Parameters to
  validate. Reopening a stream MUST NOT permit unbounded resets of initial-message allowances
  within an admitted connection.

## Byte rate

A metered announcement row is charged by payload bytes in place of a message cadence. Its bucket
belongs to the connection, as the cadence buckets do, so a session that ends and reopens on the
same connection finds it as the last session left it. Memory and burst are separate numbers: the
stream's receive share bounds the bytes held, and a bucket's depth is a count of tokens.

- The sender MUST pay its own bucket for each frame before handing the frame on. Its bucket holds
  at most the row's opening allowance and starts full.
- The sender MUST NOT hold more than the row's sender allowance of paid bytes that are not yet
  written into the stream.
- The receiver's depth is the opening allowance, plus the sender allowance, plus the stream receive
  window it granted on that connection. It refills an eighth faster than the sender's rate. Every
  paid byte not yet read sits in the sender's buffers or in the stream window, which flow control
  caps, so a conformant sender never empties it.
- An overrun is a violation. The receiver closes the connection with the cause
  `ordered_byte_rate_overrun`.
- A byte-rate row is the only row whose exhaustion closes the connection. A cadence row records
  and forwards on exhaustion, because buffered arrivals after a stall cannot prove a violation. The
  receiver depth above counts every byte such a stall can buffer, so an overrun does.

## Capacity admission

The receiver MUST start response work only when worker capacity and bounded output capacity are
available. When capacity is unavailable, it MUST stop draining the affected request stream, or
admit each request as a bounded commitment and wait for capacity outside the reader. Under the
second option, admitted commitments MUST stay within the protocol inflight bound, and the receiver
MUST acquire execution and output capacity before producing each response. Capacity release MUST
resume eligible processing. Local capacity exhaustion is not a peer violation.

- Execution slots MUST bound actual running work. Protocol inflight limits bound accepted
  commitments and MAY exceed execution slots. A sender MUST obey advertised inflight limits.
  Exceeding a protocol limit is distinct from finding all local workers occupied.
- The implementation MUST bound per-peer and node-wide execution, read-ahead, retained storage
  results, decoded data, and unsent output. It MUST acquire capacity before producing data that
  consumes it. It MUST NOT drain QUIC into an unbounded application queue.
- A job MUST retain its execution slot until the underlying operation finishes. Cancellation,
  connection closure, or dropping a waiting future MUST NOT release capacity still used by an
  operation. No separate serving query-result timer is required. Finished work and discarded
  output MUST release their owned resources exactly once.
- Pausing reads MUST propagate to the QUIC receive buffer. The transport MUST stop extending stream
  credit as that buffer fills. The accounting MUST include bytes already authorized by existing
  credit. Connection credit MUST leave room for required independent streams to progress.
- A paused request reader MUST NOT trap responses or control messages needed to finish active
  work. This includes simultaneous requests in both directions on one connection. The stream
  arrangement and bounded queues MUST demonstrate this property before deployment.
- Waiting work MUST NOT hold shared locks or writers. Capacity waiting MUST NOT require artificial
  byte-rate tokens, refill timers, or a second delayed-request scheduler. A resumed message MUST
  NOT consume cadence or reservation state twice.
- Empty responses and control updates still consume CPU or storage work. Their processing MUST
  obey bounded execution and yield to other runnable work even when output backpressure is weak.

### Outbound write lifetime and neutral output-stall closure

Bounded output capacity prevents a peer that stops reading from consuming unbounded memory, but
relying solely on per-frame write timeouts allows a trickle reader to hold an `N`-frame response's
output budget for `N × base_timeout` (V12 F-501) and allows a silent non-reader to churn streams
indefinitely while pinning send buffers and send-window drain leases (#1888).

The transport enforces three orthogonal protections:

1. **Byte-bounded write lifetime (`WriteBudget`).** A stream configured with
   `StreamWritePolicy::Timeout(base_timeout)` shares a leaky-bucket time credit initialized to
   `base_timeout`, refilling 1:1 while idle (capped at `base_timeout`, never banking above
   `base_timeout`), and earning `transfer_time(wire_bytes, 100_000)` per frame at nanosecond
   precision using the `100 KB/s` floor read rate (`RESPONSE_MIN_READ_RATE_BYTES_PER_SEC`, matching
   BPv1's `REQUEST_MIN_RATE_BPS` and `tx-relay`'s `MIN_RATE`).
   - On one-shot `RequestResponse` streams, the entire response (all frames plus the final
     `SendStream::flush()`) is bounded by `base_timeout + transfer_time(total_wire_bytes, 100_000)`
     and `WriteBudget::for_response(base_timeout)`. A trickle reader cannot stretch a multi-frame
     response past its aggregate byte budget; on timeout the stream resets neutrally and drops
     its output grant and stream permit immediately.
   - On `Persistent` streams, each frame receives `remaining + earned` (so conformant peers at
     `>= 100 KB/s` can receive full 2 MiB `block_sync` frames cleanly), while consecutive slow
     writes deplete the shared `WriteBudget::for_persistent(base_timeout)` without ever banking
     above `base_timeout`.
   - Busy-episode attribution (`busy_since`) is preserved across microsecond inter-frame gaps and
     fast write-ahead completions while `remaining < base_timeout`, resetting only once the bucket
     refills to `base_timeout` or completes a full `base_timeout` window without further depletion.
2. **Repeat output-stall connection closure (`CloseOutcome::OUTPUT_STALL`).**
   - A single write timeout stays neutral and keeps the connection open, tolerating an ordinary
     regulation read pause.
   - Concurrent timeouts whose budget-depleting episode started at or before the previous recorded
     episode's timeout coalesce into that episode without advancing its timestamp (preventing
     staggered timeouts from chaining indefinitely).
   - Timeouts caused by local `send_window` priority starvation — where `zakura-quic` confirmed via
     per-stream `SendStream::is_send_window_starved()` that a higher-priority sibling consumed the
     freed send window ahead of the stream, connection-level `DATA_BLOCKED` did not fire, and both
     connection-wide `accepted_send_bytes` and `acked_bytes` advanced at or above `100 KB/s` over
     the episode — are ignored and do not record an episode. Using the per-stream starvation flag
     keeps priority-starvation immunity intact even when an unrelated stream (such as `tx-relay`)
     blocks on its own `MAX_STREAM_DATA`, while defeating both decoy-stream `MAX_STREAM_DATA`
     spoofing and pre-stall receive-window burst ACKs.
   - A second distinct stall episode (`REPEAT_STALL_EPISODES = 2`) whose `stalled_since` falls
     within our local `quic_idle_timeout` window (not the peer-negotiated `idle_timeout`, so a
     peer cannot advertise a short timeout to force premature decay) closes the QUIC connection
     neutrally (`ZAKURA_CLOSE_NEUTRAL`, `CloseOutcome::OUTPUT_STALL`, `NeutralCause::StallPolicy`
     — no protocol fault or ban).
   - On persistent streams using `FrameWriteClaim` (`block_sync`, `header_sync`, `discovery`), the
     write timeout is reported before the claim drops and cancels the session's `stream_token`.
   - Services that isolate a stalled peer by retiring and parking only their own session — notably
     `tx-relay` (#2887, 180-second session park) — opt out via
     `Service::close_connection_on_output_stall() == false`, so a stalled `tx-relay` peer never
     tears down shared BPv1, block-sync, or header-sync traffic on the same connection.
   - Legitimate peer cancellation (`STOP_SENDING`) and local encode failures never count as output
     stalls.
3. **Connection-wide zero-progress send-stall watchdog.** While outbound streams remain blocked
   waiting for QUIC acceptance (`send_blocked_streams > 0`, or `DATA_BLOCKED` active with queued
   send bytes) and the block is connection-wide (`DATA_BLOCKED` active, or live
   `bytes_in_flight > 0`), the watchdog anchors a `min(3 × OUTBOUND_STREAM_WRITE_TIMEOUT,
   local_quic_idle_timeout)` (`30 s` at default) observation window that does not reset on 1-byte
   `MAX_DATA` or 1-packet ACK trickles. It closes neutrally with `CloseOutcome::OUTPUT_STALL` (and
   releases all held output and send-window drain leases) on any of three conditions:
   - `DATA_BLOCKED` active and `delta_accepted < min_rate_bytes(elapsed)` (silent `MAX_DATA = 0`
     or sub-floor `MAX_DATA` trickle);
   - blackhole with live `bytes_in_flight > 0` and `delta_acked == 0`;
   - congested connection-wide `cwnd`/`send_window` ACK trickle with
     `bytes_in_flight >= min(cwnd, send_window) / 2` and `delta_acked < min_rate_bytes(elapsed)`
     (immune to decoy `STREAM_DATA_BLOCKED` frames while leaving uncongested app-limited siblings
     beside an opted-out `tx-relay` stream blocked on `MAX_STREAM_DATA` undisturbed).
   Idle connections and single-stream `MAX_STREAM_DATA` blocks without live in-flight bytes never
   arm the timer, and predicate-gated `watch::Receiver::wait_for` keeps idle/healthy connections
   completely quiet.

## Message rules

### Discovery — stream 4, version 2

Discovery MUST carry discriminators `1..=5` in the frame header. It MUST remove the payload
discriminator used by version 1. The remaining field order and integer encodings stay unchanged.
`Hello`, `GetPeers`, and `GetServices` share a minimum send interval. A capacity of 42 covers the 15-second
sender interval across a 600-second connection-wide outage, plus the initial message and one more.
The buffered arrivals after such an outage cannot prove a sender violation, so exhaustion is
recorded and the message proceeds. The outstanding-request limit, verification slots, and the
identical-record skip bound the work that the excess messages can cause.

The following limits apply to every discovery message:

```text
MAX_DIRECT_ADDRS             = 8
MAX_SERVICES_PER_RECORD      = 8
MAX_SERVICE_ID_BYTES         = 32
MAX_DISCOVERY_RECORDS        = 32
MAX_EXCLUDED_NODE_IDS        = 256
MAX_SERVICE_SUMMARIES        = 8
MAX_SERVICE_SUMMARY_BYTES    = 256
MAX_NODE_KEYS                = 32
NODE_RECORD_FIELDS_MAX       = 1,637 bytes
RECORD_SIGNATURE_ROOM        = 7,896 bytes
NODE_RECORD_BODY_MAX         = 9,533 bytes
NODE_RECORD_MAX              = 9,601 bytes
SERVICE_ENVELOPE_MAX         = 294 bytes
```

A record body is its fields and then an extension area of TLVs: a `u16` type, a `u16` length and
a value, all little-endian. `NODE_RECORD_FIELDS_MAX` is the longest key list with the most and
largest addresses and services. `NODE_RECORD_BODY_MAX` adds `RECORD_SIGNATURE_ROOM` to it, and
`NODE_RECORD_MAX` adds the 4-byte body length and the 64-byte Ed25519 signature.

A record carries its author's whole key list, so `MAX_NODE_KEYS` sizes the fields. A key list is a
count byte and 34 bytes per entry (zakura-quic ID-8): 1,089 bytes for 32 entries, where 4 entries
took 137. The other 548 bytes of `NODE_RECORD_FIELDS_MAX` are unchanged: the protocol range,
network, chain, sequence, expiry and counts, 8 IPv6 addresses and 8 service ids of 32 bytes. A
record of a node with the two keys of this release is no longer than before.

`RECORD_SIGNATURE_ROOM` is kept free for a second record signature. It is two extensions, each a
`u16` type, a `u16` length and a value: a public key and its signature. This release signs a
record with Ed25519 alone and neither reads nor writes a second signature. The room is reserved
now because it can't be added later:

A record is signed twice, with Ed25519 and with ML-DSA-65 (zakura-quic ID-7). The ML-DSA-65
signature and the author's ML-DSA-65 public key are the last two TLVs of the extension area, and
use 5,269 bytes of `RECORD_SIGNATURE_ROOM`:

```text
record          = body length (u32) | body | Ed25519 signature (64 bytes)
body            = fields | extension area
extension area  = other TLVs | key TLV | signature TLV
key TLV         = type 0x0001 | length 1,952 | ML-DSA-65 public key
signature TLV   = type 0x0002 | length 3,309 | ML-DSA-65 signature

Ed25519 signs   "zakura-node-record-v1" | format version (u16) | body
ML-DSA-65 signs "zakura-node-record-v1" | format version (u16) | fields | other TLVs | key TLV
                under the FIPS 204 context "Zakura node record ML-DSA-65 v1"
```

- The key travels in full because a record's key list carries every key but the Ed25519 one as a
  32-byte fingerprint, and a reader verifies a relayed record without asking its author for
  anything. The reader checks the key against the list's fingerprint before it uses it.
- The ML-DSA-65 signature covers everything in the body but itself. The Ed25519 signature covers
  the whole body, so it also fixes which ML-DSA-65 signature the record carries.
- The encoding is canonical: the area is whole TLVs, types 1 and 2 each appear exactly once, as
  the last two and in that order, with exactly these lengths. Nothing follows the signature TLV.
- A TLV of any other type is the author's to define. A receiver keeps it byte for byte, relays the
  record unchanged, and checks both signatures over it. Such TLVs may sit in any order before the
  key TLV and may repeat.

`RECORD_SIGNATURE_ROOM` was sized before a record carried a signature in it, and it can't grow
later: a receiver MUST refuse a record body above `NODE_RECORD_BODY_MAX`, so a release that needed
a larger body would have every node of this release drop its records. The size is that of an
SLH-DSA-128s key and signature (FIPS 205): 32 and 7,856 bytes, 7,896 with the two headers.

| Scheme | Key | Signature | With headers | Fits alone | Fits beside ML-DSA-65 |
| --- | --- | --- | --- | --- | --- |
| ML-DSA-65 (FIPS 204), the handshake's level and this release's record signature | 1,952 | 3,309 | 5,269 | yes | - |
| ML-DSA-87 | 2,592 | 4,627 | 7,227 | yes | no, 12,496 together |
| SLH-DSA-128s | 32 | 7,856 | 7,896 | yes, sets the size | no, 13,165 together |
| SLH-DSA-192s, the next smallest SLH-DSA signature | 48 | 16,224 | 16,280 | no | no |

- A record with the largest fields has 2,627 bytes left for other TLVs. A record with shorter
  fields may use the difference too, because the bound is on the whole body.
- A second post-quantum key and signature do not fit beside the ML-DSA-65 pair. A release that
  replaces ML-DSA-65 while nodes of this release still require it needs a larger body, which is a
  hard break (zakura-quic COMPAT-13).

Any node can fill the extension area of its own records, so every bound that scales with a record
uses `NODE_RECORD_MAX`, whatever a typical record holds.

What a node accepts and what it sends differ for `Peers`. A node MUST accept a `Peers` up to the
row's cap, 307,234 bytes. It MUST NOT send one above `SERVED_PEERS_MAX`:

```text
SERVED_PEERS_MAX             = 67,562 bytes
```

The budget includes the two-byte count and twelve default signed records of 5,630 bytes each.
Seven maximum-sized records fit. The responder sends the longest prefix of the sample that fits
both the request and this byte budget. A discovery-only connection can return that sample in
one exchange. On shared connections, a requester can ask again after 15 seconds and exclude
records it has stored.

#### `Hello` — Announcement, discriminator 1

- **Frame**
  - payload cap = 9,601 bytes
- **Decode** — [`validate_record_body_bounds`][record-bounds], [`validate_service_id`][service-id]
  - addresses <= 8
  - services <= 8
  - service ID length = 1..=32 ASCII bytes
  - `protocol_min <= protocol_max`
  - key list = 1..=32 entries of a `u16` tag and 32 bytes, tags nonzero and strictly increasing
  - an Ed25519 entry (tag 1) holds a valid key; an entry with any other tag is kept as it is
  - record body <= 9,533 bytes, extension area included
  - exact consumption
  - the extension area is not parsed at decode: it is kept as bytes
- **Verify** — [`ZakuraNodeRecord::verify`][record-verify], with time-varying import policy split
  from [`validate_record_body_for_import`][record-import]
  - the key list has an Ed25519 entry and an ML-DSA-65 entry
  - Ed25519 signature, by the Ed25519 key in the record's key list
  - extension area is whole TLVs that end in one key TLV and one signature TLV, in that order,
    with exact lengths and no other TLV of either type
  - the key TLV's key has the fingerprint in the key list's ML-DSA-65 entry
  - ML-DSA-65 signature, by that key
  - network and chain IDs
  - protocol overlap
  - record author (the hash of its key list) == authenticated peer
- **Cadence**
  - capacity = 42
  - refill = 1 message / 7 seconds
  - on_empty = record and forward (exhaustion is not a violation)

The sender MAY send one initial `Hello`. It MUST send later `Hello` messages at least 15 seconds
apart. Zakura queues its current signed record once per discovery stream and again when it
changes. Peer and live-service queries continue at their normal cadence. Receivers still accept
a repeated valid record. On a discovery-only connection the dialer normally closes after its
first exchange, once it has processed the received records and written its admitted answers.
Both ends use one eight-second budget from the start of the discovery-only exchange. The dialer
waits for its requested peer list, including an empty reply, and closes once its admitted work
has settled. The listener allows the dialer the remaining time to finish and close.
Shared connections continue refreshing. The handler MUST apply sequence and
expiry policy. It need not maintain a separate relevance snapshot. A repeated valid record MUST
still satisfy initial-exchange progress when the receiver already knows that record.
A failed extension, key or ML-DSA-65 check MUST disconnect the sender, as a failed Ed25519
signature does. The Ed25519 check runs first, as it did when it was the only one. The order
changes no verdict.
Verify MUST run before the discovery book lock and off the async runtime, in a blocking task that
holds one of the node's verification slots. A record identical to the stored one skips it. Expiry and sequence checks MUST return `Drop`
for obsolete records because clock passage and local record
state can make an otherwise valid record obsolete. The handler MUST NOT store an address that is
not globally routable unless local policy allows that address class. A stored record's sequence
comparison ends when the stored record expires, so a peer that reset its sequence recovers after
expiry.

#### `GetPeers` — Request, discriminator 2

- **Frame**
  - payload cap = 8,470 bytes
- **Decode** — [`validate_query_fields`][query-fields]
  - limit = 1..=32
  - wanted services <= 8
  - excluded node IDs <= 256
  - service IDs are 1..=32 ASCII bytes and unique
  - excluded node IDs are sorted and unique
  - exact consumption
- **Cadence**
  - capacity = 42
  - refill = 1 message / 7 seconds
  - on_empty = record and forward (exhaustion is not a violation)
- **Capacity**
  - one outstanding `GetPeers` per peer stream
  - bounded sampling work and queued response bytes

The sender MAY send one initial `GetPeers`. It MUST send later requests at least 15 seconds apart
and wait for the previous response before sending the next request. Configurable refresh intervals
MUST obey this minimum. Zakura asks on each new stream. On shared streams it checks every 15 seconds:
when the ordinary connection target is met and the book has at least two distinct, unconnected
peers eligible for ordinary dials, it waits 60 seconds between peer queries. The candidate dialer
checks both thresholds each round, accounting for preferred places, identity moves and route
admission. A registration change or an assessment two seconds old clears the backoff.
Otherwise it asks on this refresh.
Live-service queries keep their 15-second interval.
The handler MUST bound sampling work independently of discovery-book size.
It MUST apply `wanted_services` when it samples the discovery book. It MUST sample
qualifying records at random. It MAY apply the excluded node IDs on a best-effort basis: exclusion
improves sampling efficiency and does not entitle the sender to enumerate the book. The handler
MUST send exactly one `Peers` response for every admitted request.

#### `Peers` — Response, discriminator 3

- **Frame**
  - absolute payload cap = 307,234 bytes
  - reservation payload cap = 2 + reserved_limit * 9,601 bytes
- **Decode** — [`validate_record_body_bounds`][record-bounds]
  - count = 0..=reserved_limit
  - records <= 32
  - node IDs unique
  - exact consumption
- **Reservation**
  - one outstanding `GetPeers` on this stream
  - bounds count and payload bytes
  - consumed by this message
- **Verify** — the signature and immutable import checks from
  [`ZakuraNodeRecord::verify`][record-verify] for each record, before the discovery book lock
  - the key list has an Ed25519 entry and an ML-DSA-65 entry
  - Ed25519 signature
  - extension area, key fingerprint and ML-DSA-65 signature, as for `Hello`
  - record body bounds
  - network ID and chain ID
  - structurally valid protocol range

A malformed record, an invalid Ed25519 signature, a missing, misplaced or invalid ML-DSA-65 key or
signature, wrong network, or wrong chain MUST disconnect the relaying peer. A conformant relay
verified both signatures before it stored the record, so it never sends one that fails either.
The handler MUST discard an otherwise valid record whose protocol range does not overlap
local support. A relaying peer can legitimately know nodes with different protocol compatibility.
The handler MUST likewise discard, and MUST NOT disconnect the relaying peer for, a record whose
key list is well formed but lacks the Ed25519 entry or the ML-DSA-65 entry (zakura-quic ID-11).
The handler decides this from the key list alone, before it checks a signature. A relay passes
on key lists it cannot read, byte for byte, so such a record is never the relay's fault.
One blocking task verifies a whole `Peers` under one verification slot: at most 32 records of two
signatures each. Records identical to stored ones skip it. A record that verifies and is then
discarded is not stored, so it is verified again each time it arrives.
Expiry MUST remain a handler policy check because a record can expire in transit.
The handler MUST discard an otherwise valid record when local staleness, expiry,
address, or storage policy rejects it. The handler MUST NOT store an address that is not globally
routable unless local policy allows that address class. Storage policy MUST bound the number of
stored records attributed to each source peer.

#### `GetServices` — Request, discriminator 4

- **Frame**
  - payload cap = 1,090 bytes
- **Decode** — [`validate_get_services`][get-services], [`validate_service_id`][service-id]
  - wanted services <= 32
  - service IDs are 1..=32 ASCII bytes and unique
  - exact consumption
- **Cadence**
  - capacity = 42
  - refill = 1 message / 7 seconds
  - on_empty = record and forward (exhaustion is not a violation)
- **Capacity**
  - one outstanding `GetServices` per peer stream
  - bounded summary generation and queued response bytes

The sender MAY send one initial `GetServices`. It MUST send later requests at least 15 seconds
apart and wait for the previous response before sending the next request. Configurable refreshes
MUST obey this minimum. The receiver MUST acquire output capacity before generating summaries.

The handler MUST apply `wanted_services`. An empty list means all supported services. The handler
MUST send exactly one `Services` response for every admitted request.

#### `Services` — Response, discriminator 5

- **Frame**
  - absolute payload cap = 2,394 bytes
  - reservation payload cap = 42 + reserved_summary_count * 294 bytes
- **Decode** — [`validate_services`][services-validate]
  - summaries <= 8
  - service ID length = 1..=32 ASCII bytes
  - summaries contain only reserved service IDs
  - summary length <= 256 bytes
  - service IDs unique
  - exact consumption
- **Reservation**
  - one outstanding `GetServices` on this stream
  - supplies allowed service IDs, summary count, and payload cap
  - an empty request reserves all service IDs and eight summaries
  - consumed by this message
- **Verify** — [`validate_summary_envelope`][summary-envelope] for the envelope, and
  [`import_connected_peer_services`][services-peer-binding] for the peer binding
  - each known envelope tag matches the service ID
  - each known summary decodes strictly
  - an unknown summary stays length-bounded and is ignored
  - `node_id` == authenticated peer

The handler MUST apply expiry and state-update policy after reservation consumption. An empty
summary list remains legal and clears the peer's live service state. Unchanged summary contents MAY
renew validity. The handler MUST NOT suppress renewal merely because service values match.

### Header sync — stream 5, version 9

Header sync version 9 uses capability bit 10. It replaces version 8 without a compatibility path.
Capability bit 5, which identified version 8, is retired and MUST NOT be reused. A peer that offers
only version 8 negotiates no header sync stream.

This section defines version 9's encodings and subscription rules. Section 5 of the [fork-aware
header chain engine specification](fork-aware-header-chain-engine.md) states the header chain rules
that apply to them.

The header credit, sent-cursor ring, grant minimum, and `Status` interval below have the evidence
that Parameters to validate requires. The
[header sync plan](../design/property-testing-header-sync.md#measured-evidence) records it.

Header sync version 9 MUST allow discriminators `1..=4` in the frame header. It MUST remove the
duplicate payload discriminator used by version 8. Let `H` equal 1,487 bytes on Mainnet and Testnet
and 177 bytes on Regtest. For a selected auxiliary schema, let `A` equal 156 bytes for V1 and zero
otherwise. Let `P` equal `HEADERS_RESPONSE_FIXED_BYTES + H + 4`, the smallest legal page on the
network: 1,573 bytes on Mainnet and Testnet and 263 bytes on Regtest. The following subscription
limits apply:

```text
MAX_HS_PUSH_CREDIT_HEADERS   = 4,000
MAX_HS_PUSH_CREDIT_BYTES     = 8 MiB
MAX_HS_SUBSCRIPTIONS         = 1 live or closing subscription per peer
HS_PUBLISHER_SLOTS           = 2 live or closing subscriptions per peer
MAX_HS_RANGE                 = 4,000 headers per response
HEADERS_RESPONSE_FIXED_BYTES = 82 bytes
HEADERS_OUTCOME_BYTES        = 41 bytes
HS_SENT_CURSOR_RING          = 4,096 sent cursors per subscription
```

The cap test pins `HEADERS_RESPONSE_FIXED_BYTES` to the codec. The frame cap already has an
implementation in [`HeaderSyncMessage::check_payload_size`][hs-payload-size].

`Status` retains the version 8 fields in the same order: work-anchor height and hash, selected-tip
height and hash, 32-byte cumulative work, oldest-retained height, maximum headers per response,
maximum subscriptions, maximum message bytes, and the auxiliary-schema mask. Removing the payload
discriminator makes its encoded size 122 bytes.

A subscription has **reached its initial target** when the hash of its receive cursor equals
`initial_target_tip_hash`, or at `Open` when a sent locator equals it. Until then the publisher
serves the path to that target. A subscription that reaches its target at `Open` has no path to
serve, so the publisher sends no path page for it. After the subscription reaches its target, the
publisher pushes descendants of the target as its selected chain grows.

`SubscribeHeaders` replaces `GetHeaders`. A subscription binds its initial pages to one advertised
target. After the subscription reaches the target, it authorizes pages that extend the target, each
extending the one before. It allows at most the declared outstanding header and byte credit. Credit
is renewable, so the publisher can keep the link full without accepting an unbounded push.

`SubscribeHeaders` encodes an operation byte, a `u64` subscription ID, a `u32` update sequence, a
32-byte target hash, a `u32` acknowledged height, a 32-byte acknowledged hash, two `u64`
acknowledged counts, a locator-count byte, up to 13 locator hashes, two `u32` credit grants, and a
schema byte. Its maximum encoded size is 523 bytes. `Grant` and `Close` carry no locator hashes, so
they encode to 107 bytes. The operation byte is 0 for `Open`, 1 for `Grant`, and 2 for `Close`.

A subscription **cursor** is the tuple `(height, hash, headers, bytes)`. The start cursor is the
first locator's height and hash with zero counts. A page's cursor is the height and hash of its last
header, with the cumulative header and byte credit that the subscription's pages consumed through
that page. Both sides record each page's cursor when the page spends its credit. The receive
cursor is the cursor of the last page received, or the start cursor before any page. Each update's
acknowledged fields carry one cursor in that order. The publisher compares cursors by equality of
all four fields. It never orders them. Every cursor of one subscription is distinct, because the
start has zero counts and each page consumes at least one header.

`Headers` retains the version 8 response fields and order. It renames `request_id` to
`subscription_id` and `complete` to `reaches_initial_target`. The fixed fields occupy 82 bytes.
`reaches_initial_target` is true exactly on the page whose last header is the initial target and is
false on every other page. `HeadersOutcome` encodes the `u64` subscription ID, the 32-byte initial
target hash, and a one-byte outcome.

#### `Status` — Announcement, discriminator 1

- **Frame**
  - payload cap = 122 bytes
- **Decode** — [`HeaderSyncMessage::decode`][hs-decode]
  - `work_anchor_height <= selected_tip_height`
  - `oldest_retained_height <= selected_tip_height`
  - `max_headers_per_response` = 1..=`MAX_HS_RANGE`
  - `max_subscriptions` = 1
  - `max_message_bytes` = `HEADERS_RESPONSE_FIXED_BYTES + H + 4 + A` ..= 2 MiB for every advertised
    auxiliary schema
  - `tree_aux_schema_mask` contains only known bits
  - exact consumption
- **Cadence**
  - capacity = 602
  - refill = 2 messages/s
  - on_empty = record and forward (exhaustion is not a violation)

`Status` keeps the publication rules of version 8. Each side MUST send its current `Status`
immediately after the session opens, because `Open` selects its target from a received `Status`.
Each side MUST send an updated `Status` after any committed transition that changes its selected
tip, work anchor, retention floor, or advertised serving caps. It MUST refresh at least once per
configured `status_refresh_interval`, 30 seconds by default, as a liveness signal. It MAY coalesce
rapid changes, but it MUST send the newest snapshot within two seconds of its commit. It MUST NOT
send two `Status` messages less than one second apart. Silence or a stale `Status` is grounds for
local rescheduling, never a protocol violation. The handler MUST retain bounded latest-status state
and SHOULD suppress redundant target-selection work. It need not maintain a separate relevance
snapshot. `work_anchor_height` is the height of the sender's finality anchor.
`oldest_retained_height` is the lowest height for which the sender retains headers.

The receiver capacity allows 600 messages buffered over the maximum ten-minute transport outage,
plus the initial message and one message of jitter. The refill runs at twice the sender rate.

#### `SubscribeHeaders` — Request, discriminator 2

- **Frame**
  - payload cap = 523 bytes
- **Decode** — [`HeaderSyncMessage::decode`][hs-decode]
  - operation is `Open`, `Grant`, or `Close`
  - `subscription_id != 0`
  - `Open` has `update_sequence = 0` and 1..=13 unique locator hashes
  - `Grant` and `Close` have `update_sequence > 0` and no locator hashes
  - `added_header_credit <= 4,000`
  - `added_byte_credit <= 8 MiB`
  - `Grant` has `added_header_credit >= 1` or `added_byte_credit >= P`
  - exact consumption
- **Reservation**
  - `Open` takes one of `HS_PUBLISHER_SLOTS` publisher slots and creates bounded send state
  - `Grant` and `Close` match one live subscription or one terminal tombstone
  - `update_sequence` increases by exactly one
  - `initial_target_tip_hash` and `tree_aux_schema` remain fixed
  - on a live match, the acknowledged cursor equals the current acknowledgement or one entry of
    the sent-cursor ring (capacity = `HS_SENT_CURSOR_RING`)
  - granted minus acknowledged header credit <= 4,000
  - granted minus acknowledged byte credit <= 8 MiB
  - on a tombstone match, granted credit <= consumed credit + the window, in headers and bytes
  - a tombstone records whether the publisher received `Close` before the end, and then every
    matching update returns `Disconnect`
  - terminal tombstones <= `HS_PUBLISHER_SLOTS`
- **Capacity**
  - a conformant subscriber holds one live or closing subscription per peer
  - the publisher admits up to `HS_PUBLISHER_SLOTS` per peer
  - bounded control processing and response production
  - `Close` processing MUST NOT wait for serving worker or output capacity

The publisher MUST process updates atomically in stream order. It MUST bound control-processing
work before yielding to other runnable work. Grant processing MUST NOT allocate an unbounded queue
of response jobs. Credit authorizes future responses; it does not allocate executing workers.
The implementation MUST preserve control progress while response output is blocked.

Before its first page, an `Open` walks the initial target's ancestry down to the nearest locator.
After the subscription reaches its target, its first following page walks again, from the selected
tip down to the target. A page pays for itself in output bytes, but a walk deeper than its page does
not. The publisher MAY meter `Open` walks per connection and hold an `Open` until the meter allows
it. A near-tip `Open` without auxiliary records costs about as much as a small page: its first page
reaches the initial target within a few headers, and the selected tip is within as many headers
above the target. The meter SHOULD NOT hold a subscriber that opens a new subscription a few headers
behind each new tip.

Zakura charges an `Open` one walk token when its first page job starts, and returns it when that
first page reaches the target within 16 headers, the selected tip is at most 16 headers above the
target, and the `Open` asks for no auxiliary records.

`Open` MUST carry `1..=13` unique locator hashes. Its acknowledged cursor MUST be the start
cursor. It MUST add nonzero header and byte credit. The byte credit MUST fit the fixed response
fields and one entry under the selected schema. The subscriber MUST select the target from a
received `Status`. It MUST create the local subscription reservation before it sends `Open`.

`Grant` MUST carry no locator hashes. It MUST acknowledge a cursor accepted from this subscription.
It MUST add at least one header of credit or at least `P` bytes of credit. The subscriber MUST add
the credit to its local subscription reservation before it sends `Grant`. Until the subscription
reaches its initial target, the resulting header and byte credit MUST fit at least one legal
nonempty page. A smaller grant stalls the subscription: the publisher cannot legally send a page,
and the subscriber waits for one. After the subscription reaches its target, the publisher may have
nothing to send. The subscriber does not need to hold credit for a full page in that state. The
subscriber SHOULD keep header and byte credit for at least one page outstanding on a live
subscription.

Every `Open` and `Grant` adds at least one header or `P` bytes, and the window and the tombstone
bound below keep a subscription's total granted credit within the credit its pages consumed plus
one window. So the `Open` and `Grant` updates of one subscription number at most:

```text
4,000 + sent_headers + floor((8 MiB + sent_bytes) / P)
```

`sent_headers` and `sent_bytes` count the pages the publisher sent on that subscription. Before any
page, the bound is 9,332 updates on Mainnet and Testnet and 35,895 on Regtest. Each sent header
raises it by at most three. A conformant subscriber can always meet the minimum. Once it
accepts every received page and its unspent credit cannot fit a page, its window has room for at
least one header or at least `P` bytes.

`Close` MUST carry no locator hashes or added credit. The publisher MUST stop producing new pages
when it receives `Close`. It MUST send `HeadersOutcome(SubscriptionClosed)` after every page already
queued unless it already queued a terminal outcome. After a `Close` matches a live subscription, a
further `Grant` or `Close` on that subscription MUST return `Disconnect`, both before and after the
subscription ends.

A subscription holds a publisher slot from `Open` until its terminal outcome's transport write
finishes. The slot also reserves that outcome's output, so exhausted data credit and busy output
cannot prevent closure. A conformant subscriber holds at most `MAX_HS_SUBSCRIPTIONS` slots on the
publisher's tally when its `Open` arrives. As with `GetBlocks` commitments, the publisher acts only
above a conservative margin. An `Open` that arrives while one slot is held MUST be admitted and
served, and the publisher SHOULD count it in `zakura.p2p.subscription.over_limit`. An `Open` that
arrives while both slots are held MUST return `Disconnect`. Per-peer send state, credit, and
sent-cursor rings are therefore bounded at `HS_PUBLISHER_SLOTS` subscriptions.

Ending a subscription leaves a terminal tombstone. The publisher MUST retain it until it receives a
crossing `Close` or the next `Open`. The tombstone prevents a conformant update that crossed the
terminal outcome from causing a violation. A tombstone match validates the subscription ID and the
update sequence, which continues from the last update the publisher applied. It does not check the
acknowledged cursor.

The rules below apply to a tombstone that the publisher's own terminal outcome left, where updates
can honestly cross that outcome.

The tombstone keeps the subscription's granted and consumed credit. A crossing `Grant` that would
raise granted credit above consumed credit plus the window, in headers or in bytes, MUST return
`Disconnect`. A conformant subscriber stays within that bound because it acknowledged only pages
that the publisher sent before the end. A crossing `Grant` within the bound MUST return `Drop` and
MUST NOT consume the tombstone. Its credit still counts toward the tombstone's granted credit, so
later crossing grants cannot reuse the same room. A crossing `Close` MUST return `Drop` and consumes
the tombstone.

The subscriber MUST receive the terminal outcome before it sends the next `Open`. The next `Open`
clears every tombstone and MUST use a different subscription ID. The terminal outcome consumes no
header or byte credit.

The publisher MUST split output into frames that satisfy its advertised per-response count and byte
limits. It MAY send several frames without another `Grant` while credit remains. It MUST NOT treat
bytes sent on the ordered stream as new credit. The sent-cursor ring MUST hold at least the
maximum number of unacknowledged pages. Granted minus acknowledged header credit MUST NOT exceed
4,000, and granted minus acknowledged byte credit MUST NOT exceed 8 MiB. Every page carries at least
one header, so at most 4,000 pages are unacknowledged and `HS_SENT_CURSOR_RING` always suffices.

On a live match, the publisher compares an update's acknowledged cursor with its current
acknowledgement first and then with the sent-cursor ring. A ring match acknowledges that page and
every earlier one. Any other cursor MUST return `Disconnect`, including one that the publisher
already passed.

#### `Headers` — Response, discriminator 3

- **Frame**
  - absolute payload cap = 2 MiB
  - reservation payload cap = min(publisher_advertised_message_bytes,
    remaining_subscription_byte_credit)
- **Decode** — [`HeaderSyncMessage::decode`][hs-decode]
  - `subscription_id != 0`
  - `header_count` <= remaining header credit
  - encoded payload bytes <= remaining byte credit
  - response schema matches the subscription
  - `header_count >= 1`
  - `reaches_initial_target` is 0 or 1
  - `body_size <= 2,000,000`
  - canonical network solution size
  - exact consumption
- **Reservation**
  - identity = (`subscription_id`, work scope, `initial_target_tip_hash`, sent locator entries,
    requested schema)
  - the first parent is a sent locator, and it is the initial target when a sent locator equals
    the target; each later parent equals the hash of the reservation receive cursor
  - consume `header_count` and the encoded payload bytes
  - advance the receive cursor
  - require `reaches_initial_target` exactly when the final header hash equals the initial target
  - record when the initial target is reached, at `Open` or by a marked page, and reject any later
    marker
  - remain live
- **Verify** — [`prepare_headers`][prepare-headers], the context-free header validator, over the
  decoded page. It establishes the supported encoding version, the locally computed hash, the
  inferred height, the commitment interpretation, the canonical compact target, the hash-to-target
  filter, the Equihash solution under the network proof-of-work policy, and the per-block work.
  Header sync already calls it on this path in
  [`header_sync_driver`][hs-driver]. The individual rules live in
  [`validation::context_free`][context-free].

Page linkage is a reservation rule, not a context-free one. It holds against the sent locator and
receive cursor in the local reservation, so [`prepare_headers`][prepare-headers] cannot decide it.

The first page MUST extend the highest sent locator that is the initial target or one of its
ancestors. The publisher MUST reach the initial target before it pushes a descendant beyond that
target. Each later page MUST extend the preceding page on the ordered stream. After reaching the
initial target, the publisher MAY push a new header immediately when its selected chain extends the
subscription's last header and credit remains. That header is the last one the publisher sent on the
subscription, or the initial target before any page. If its selected chain no longer extends that
header, it MUST stop pushing and MUST queue `HeadersOutcome(SubscriptionSuperseded)`. The subscriber
MUST acknowledge only a cursor that passes contextual difficulty, time, chain-connection, and
auxiliary-root validation.

The publisher SHOULD produce an eligible page when credit, chain data, and execution/output
capacity are available. This specification imposes no mandatory push deadline. The subscriber MAY
track progress and select another peer under local policy. Slow progress alone is not a protocol
violation, and local failover MUST NOT revoke outstanding authorization.

Before the subscription reaches its initial target, a publisher can find history unavailable for the
requested schema, because it cannot produce the next header the path needs or the auxiliary record
that header needs under the subscription's `tree_aux_schema`. A pruned publisher, for example,
cannot derive records below the height where its commitment-tree index starts. The publisher MUST
then send the path's pages up to the last header it can serve under that schema, as credit allows,
and end the subscription with `HeadersOutcome(HistoryPruned)`. It MUST NOT wait for a record that
cannot arrive, and a page MUST NOT skip a missing record to reach records above it. Unlike version
8, the publisher MUST NOT fall back to schema 0 within a subscription. A capacity wait or a local
backend error is not `HistoryPruned`. Capacity waits pause under Capacity admission, and a local
failure returns `LocalFault`.

After the subscription reaches its target, including at `Open`, `HistoryPruned` stays illegal. A
publisher that cannot yet produce a record for a new header waits, and the subscriber MAY fail over
under local policy, as for any slow progress. `SubscriptionSuperseded` still reports only a chain
change.

On `HistoryPruned` for a V1 subscription toward an ordinary discovery target, the subscriber MAY
open its next subscription to that peer with no auxiliary schema. It SHOULD keep that downgrade for
the peer across later subscriptions and `Status` updates, and SHOULD retry V1 periodically with
backoff. If a subscription without auxiliary records also ends with `HistoryPruned`, the subscriber
SHOULD rotate to another peer or back off. `HistoryPruned` is never a peer fault. VCT repair under
LC-AUX-07 of the [fork-aware header chain engine specification](fork-aware-header-chain-engine.md)
always requests V1 and rotates suppliers instead of downgrading.

Headers taken without records do not bypass root authentication. After VCT freezes the frontier, a
missing root parks block commit until some peer supplies it. Below a pruned publisher's
commitment-tree index, roots and bodies must come from archive peers, as in version 8.

The handler MUST verify contextual difficulty, time, chain connection, and auxiliary roots. The
transition planner performs those checks; [`prepare_headers`][prepare-headers] documents the split.
The handler MUST disconnect the peer when one of those checks fails.

#### `HeadersOutcome` — Response, discriminator 4

- **Frame**
  - payload cap = 41 bytes
- **Decode** — [`HeaderSyncMessage::decode`][hs-decode]
  - `subscription_id != 0`
  - `initial_target_tip_hash` matches the subscription
  - outcome is `TargetNotRetained`, `NoLocatorIntersection`, `TargetNotSelected`, `HistoryPruned`,
    `SubscriptionSuperseded`, or `SubscriptionClosed`
  - exact consumption
- **Reservation**
  - same identity and reservation as `Headers`
  - consumes no header or byte credit
  - releases unused subscription credit
  - closes this subscription

Each outcome is legal only in its window:

| Outcome | Byte | Legal window |
| --- | --- | --- |
| `NoLocatorIntersection` | 2 | Before the first page |
| `TargetNotRetained` | 1 | Before the first page |
| `TargetNotSelected` | 5 | Before the first page |
| `HistoryPruned` | 3 | Before the subscription reaches the initial target |
| `SubscriptionSuperseded` | 6 | Any time |
| `SubscriptionClosed` | 7 | After the publisher receives `Close` |

An outcome outside its window MUST return `Disconnect`. A subscription that reaches its target at
`Open` has no window for `HistoryPruned`.

`Busy` is not a protocol outcome, and its version 8 byte, 4, MUST NOT be reused. Bytes 1 through 3
keep their version 8 meanings. Local capacity exhaustion MUST pause response-work admission under
Capacity admission. A local failure after admission MUST return `LocalFault`. `TargetNotSelected`
reports that the publisher changed its selected chain between `Status` and `Open`.
`SubscriptionSuperseded` reports that the publisher's selected chain stopped extending the
subscription cursor. Neither is a peer violation. `HistoryPruned` reports history unavailable for
the requested schema, as defined under `Headers`.

### Block sync — stream 6, regulated version 3

The regulated contract uses capability bit 8 and stream version 3. It retains version 2's
five messages and byte encodings. Version 3 changes admission and lifetime rules, not request
identity. Peers MUST negotiate version 3 before applying the following regulation rules.
Negotiation MUST select the complete behavior together: the frame table and cadence, serving
commitments, response reservations, ending checks, and Status handling. The selected stream
MUST have at least two outbound queue slots after the negotiated connection budget is split.

Version 3 replaces version 2 without a compatibility path. Capability bit 3, which identified
version 2, is retired and MUST NOT be reused. A peer that offers only version 2 negotiates no block
sync stream. Version 3 carries received Status across replacement on the same connection. Embedders
without a storage-backed range source still negotiate version 3 and MUST end every request with
`RangeUnavailable`.

The version 2 encoding requests bodies by height range. The requester still reserves the expected
header hash for each height, but the wire request does not identify that hash. Competing branches
can occupy the same height, so regulated version 3 forbids overlapping live ranges on one
connection. A future version must make request and body correlation explicit.

Block sync MUST allow discriminators `1..=5` in the frame header. The version 2 encoding also
carries the same one-byte discriminator at the start of each payload. The decoder MUST require both
copies to match. Removing the payload copy requires a new stream version. The following limits
apply:

```text
MAX_BLOCKS_PER_RESPONSE  = 128
MAX_BLOCK_BYTES          = 2,000,000 bytes
MAX_BS_RESPONSE_BYTES    = 33,554,432 bytes
MAX_BS_INFLIGHT_REQUESTS = 32,768
```

The receiver MUST advertise its actual block count, response body-byte limit, and protocol
inflight limit. The inflight limit bounds outstanding commitments; it does not specify the number
of executing storage jobs. Worker and memory capacity MUST remain bounded independently.

The requester sizes outstanding work through its existing per-peer download window
([`DownloadWindow`][bs-window]) and MUST obey the receiver's advertised inflight limit. Receiver
safety MUST NOT depend on requester adaptation. Continuous serving is legal while resources are
available. This specification adds no per-peer serving-rate setting or artificial refill delay.

Zakura's requester sends one block per `GetBlocks` and Zakura advertises a block count of 1. It
still accepts a peer's legal request for more and answers it with the first block and
`BlocksDone(1)`.

A stream layout that pauses request intake MUST preserve response and control progress in both
directions. Capacity admission defines that requirement independently of the concrete layout.

`MAX_BLOCKS_PER_RESPONSE` and `MAX_BS_RESPONSE_BYTES` both apply to one range response, and the
smaller one stops it. `MAX_BS_RESPONSE_BYTES` counts encoded block bodies and excludes message
discriminators and the terminal response. The count binds for small blocks. The byte total binds for
large ones: at `MAX_BLOCK_BYTES` the byte total admits about 16 blocks, so the count never engages
there.

#### `Status` — Announcement, discriminator 1

- **Frame**
  - payload cap = 53 bytes
- **Decode** — [`BlockSyncMessage::decode`][bs-decode]
  - `servable_low <= servable_high`
  - `max_blocks_per_response` = 1..=128
  - `max_inflight_requests` = 1..=32,768
  - `max_response_bytes` = 1..=33,554,432
  - exact consumption
- **Cadence**
  - capacity = 602
  - refill = 2 messages/s
  - on_empty = record and forward (exhaustion is not a violation)

The sender MUST NOT send two `Status` messages less than one second apart. A `Status` that
announces a new tip, meaning a higher `servable_high`, MAY follow the previous `Status` after one
second. Any other `Status` MUST wait at least 30 seconds after the previous one. That covers range
corrections, such as a pruned low end or a lower tip, and a different `tip_hash` at the same
height, which receivers do not act on. It MAY send one immediate `Status` when the connection
opens. The handler MUST retain bounded latest-status state and SHOULD suppress redundant
candidate-selection work without requiring a separate relevance snapshot.

This is header sync's `Status` cadence, so at any block pace the latest tip may go out within a
second of the previous `Status`. Heights that arrive closer together share one `Status`, and a full
outbound queue can delay it. The receiver capacity allows 600 messages buffered over the maximum
ten-minute transport outage at the one-second interval, plus the initial message and one message
of jitter. The refill runs at twice the sender rate.

#### `GetBlocks` — Request, discriminator 2

- **Frame**
  - payload cap = 9 bytes
- **Decode** — [`BlockSyncMessage::decode`][bs-decode], [`validate_block_count`][bs-count]
  - count = 1..=128
  - `start_height + count - 1 <= Height::MAX`
  - exact consumption
- **Capacity**
  - requester: outstanding requests <= the receiver's advertised inflight limit
  - receiver: serve up to twice the highest inflight limit advertised on the connection
  - bounded per-peer and node-wide storage execution, retained results, and queued output

The receiver counts a commitment from admission until its ending enters the session's ordered
output, before transmission. A conformant requester sends its next request only after it receives
an ending, so it stays within the advertised limit on that tally. As a conservative margin, the
receiver MUST serve requests above the advertised limit up to twice that limit and MUST return
`Disconnect` only for the request after that. The margin would also cover a receiver that released
commitments only when an ending's write completed, because at most one further request can follow
each ending in transit. The receiver SHOULD trace requests above the advertised limit.

The handler MUST bound storage work and retained results for each range. It MAY use bounded
sequential reads rather than retaining the whole response from one contiguous read. It MUST send
no more than one `Block` for each requested height. It MUST finish with exactly one `BlocksDone`
or `RangeUnavailable`.

Body ranges follow one snapshot of the selected header branch, including retained side-fork
bodies when first-received mining chooses a different equal-work tip. The response stops at the
first unavailable selected body rather than substituting a body from another branch at that height.

Repeated unavailable-range requests still consume lookup work. The receiver MUST bound that work
even when responses are small and output backpressure does not engage. Continuous requests MUST
yield shared execution so another runnable peer can progress. Prioritization policy remains
separate from these resource bounds.

The requester MUST NOT send overlapping live ranges on one connection. A `GetBlocks` that overlaps
a live admitted range from the same peer MUST return `Disconnect`. This rule makes every `Block`
and terminal response match exactly one range despite version 2's missing request ID.

#### `Block` — Response, discriminator 3

- **Frame**
  - payload cap = 2,000,001 bytes
- **Decode** — [`BlockSyncMessage::decode`][bs-decode],
  [`validate_encoded_block_len`][bs-block-len]
  - one complete block
  - exact consumption
- **Reservation** — [`BlockRangeRequest::expected_hash`][bs-expected-hash]
  - one live `GetBlocks` range whose next unconsumed height expects this header hash
  - consumes that hash's part of the reservation
- **Verify** — [`CheckpointVerifier::check_block`][check-block], the existing stateless block
  check. It establishes the encoding version and hash, the coinbase height, the compact target,
  and the Equihash solution, then recomputes the Merkle root. The individual rules live in
  [`block::check`][block-check].

The receiver matches a `Block` by hashing its header and comparing that hash with the committed
header hashes expected by live ranges. A block that does not match the next expected hash of exactly
one live range MUST retire the connection as a local incompatibility, without a peer-fault report or
penalty. Height-only requests do not commit the publisher to the requester's chain. The receiver
MUST retain the exchange fences until connection cleanup and requeue unreceived work. Local waits
for decode or sequencer capacity MUST pause the ending deadline. After a range's last body, its
ending deadline MUST first allow the floor-rate transfer time of the bodies that ready-order output
can put before the ending: one per other running job, from ranges that still owe a body, at most
`PEER_EXECUTION - 1` maximum-size bodies. Crediting local waits MUST NOT
release reservations or excuse a withheld ending while the reader remains active. It SHOULD briefly
avoid this supplier for the still-wanted unreceived bodies in every live exchange, including across
reconnects, without delaying other suppliers. Invalid framing, excess response bytes, and invalid
endings remain protocol violations. The publisher MUST send the blocks of a range in ascending
height order. The reservation identity commits to a header that header sync already validated, so
Verify re-checks Equihash and the target only as defense in depth. An implementation MAY skip both
checks when the header bytes hash to the expected identity. Block sync takes that option today: it
matches the hash at [`peer_routine`][bs-expected-hash] and leaves
[`CheckpointVerifier::check_block`][check-block] to run downstream. Matching a known header does not
validate its supplied body. The implementation MUST retain body-commitment checks and required
downstream consensus validation before accepting the block. It SHOULD reuse those validation paths
rather than add duplicate ingress checks.

#### `BlocksDone` — Response, discriminator 4

- **Frame**
  - payload cap = 9 bytes
- **Decode** — [`BlockSyncMessage::decode`][bs-decode], [`validate_block_count`][bs-count]
  - `start_height <= Height::MAX`
  - returned = 1..=128
  - exact consumption
- **Reservation**
  - live `GetBlocks` range with this `start_height`
  - `returned` equals the number of blocks consumed from the range and does not exceed its requested
    count
  - consumes the terminal part and closes the reservation

[`validate_block_count`][bs-count] rejects zero, so `BlocksDone` reports at least one block. A peer
that serves none of a range MUST send `RangeUnavailable` instead.

The handler MUST return every unreceived height to the work queue. A retry policy SHOULD avoid a
peer that serves no blocks for heights inside its advertised servable range.

#### `RangeUnavailable` — Response, discriminator 5

- **Frame**
  - payload cap = 9 bytes
- **Decode** — [`BlockSyncMessage::decode`][bs-decode], [`validate_block_count`][bs-count]
  - `start_height <= Height::MAX`
  - count = 1..=128
  - exact consumption
- **Reservation**
  - live `GetBlocks` range with this `start_height`
  - no block has been consumed from the range
  - `count` does not exceed the requested count
  - consumes the terminal part and closes the reservation

A sender can report a smaller count after clamping a request to its available heights.
The ending closes the entire original range. The handler MUST requeue every unreceived height in
that original range, not just the reported count. A retry policy MAY avoid this peer for the
immediate retry.

### Transaction relay — streams 9 and 10, version 2 (experimental)

`tx-relay` uses capability bit 14 and two stream kinds negotiated together as one session. A node
runs it only with the v2 stack and the pool core. The source is
`crates/zakura-network/src/zakura/tx_relay/`, and its contract is the module docs of
`tx_relay/machine.rs`.

Version 1 used capability bit 11, and its `Have` carried no fee. It is retired, and bit 11 is not
reused. A version 1 node and a version 2 node open no `tx-relay` session, so they relay no
transactions to each other over P2P v2.

| Stream | Kind | Carries | Frame cap |
|--------|------|---------|-----------|
| Data | 9 | `Have` (2) and `Tx` (4) | 2,000,000 bytes plus 4 KiB |
| State | 10 | `Hello` (1), `GetTxs` (3) and `NotFound` (5) | 4 KiB |

Haves sit behind data in one flow control, so a peer learns of new transactions only as fast as it
drains bodies. Wants never wait behind uploads. A `GetTxs` is answered on either stream: `Tx` on
the data stream, `NotFound` on the state stream. The two streams are not ordered with each other,
so a `Have` may arrive before the peer's `Hello`, and it is accepted.

An exact transaction id is 64 bytes: the mined id, then the authorizing-data digest. A transaction
before v5 carries 32 bytes of `0xFF` as its digest, as ZIP 239 defines for inventory.

```text
MAX_TX_BYTES      = 2,000,000 bytes
MAX_HAVE_ENTRIES   = 1,024
MAX_SERVES        = 16        requests this node serves at once, sent in its Hello, and the
                              most it asks of one peer at once
```

| Message | Stream | Payload | Rule | Breach |
|---------|--------|---------|------|--------|
| `Hello` | State | requests served at once (`u16`), largest transaction accepted (`u32`) | First on the state stream, once. Served requests 1 to the table's maximum. Size at most `MAX_TX_BYTES`. | Close rows 4 and 5 |
| `Have` | Data | 1 to 1,024 entries, each an exact id, the serialized size (`u32`) and the fee in zatoshis (`u64`) | Well formed. Each fee at most `MAX_MONEY`. Within the connection's `Have` byte rate. | Close rows 2 and 3 |
| `GetTxs` | State | one exact id | Sent only after the receiver's `Hello`. Within the requests that `Hello` serves. No id outstanding twice. The receiver counts a request it serves until it starts writing the `Tx`. One it answers `NotFound` takes no place, since that answer is queued at once. | Close rows 6 to 8 |
| `Tx` | Data | the requested id, then the body | Answers a request outstanding to that peer, once. Exactly the announced size, at most the requester's limit, hashes to the id, and decodes as one transaction. | Close rows 9 to 12 |
| `NotFound` | State | the requested id | Answers a request outstanding to that peer | Close row 9 |

A `Have` fee is the transaction's full fee as the sender's pool verified it, before the block's
aggregate fee split. With the size, it lets a node rank a peer's transactions by advertised fee rate
before fetching them. The receiver checks only that each fee is a valid amount: no rule compares the
fee with the body yet, so a wrong fee costs the sender nothing.

The sender serves an id only once it has queued a `Have` carrying it on the data stream. The body
then follows that `Have` on the same ordered stream, so the peer always reads the `Have` first. It
answers `NotFound` for an id it never announced to that peer, or one its pool no longer holds. It
never answers `NotFound`, and never closes a peer, because of its own load: a full queue makes it
wait.

The receiver judges a `Tx` by its id and length before it decodes the body. It drops a late answer,
one from a peer that started cooling, or one this node has no memory for, unread and without
penalty. It fetches a transaction it dropped for memory again later.

#### Closes

Each way `tx-relay` ends a peer's connection or session has one row and one owner, and the code
that closes names its row. Failures every ordered stream shares, such as a frame that stops arriving
partway, follow the [common requirements](#common-requirements) and are not listed. A stall is the
one breach that ends the session before the connection.

| Row | Breach | Owner | Ends | Recorded cause |
|-----|--------|-------|------|----------------|
| 1 | A frame the stream's table rejects: a message type the stream does not carry, reserved flags, or a payload outside its row's sizes or past the frame cap | Transport frame filter | Connection | `ordered_read_rejected` |
| 2 | `Have` bytes past the connection's byte rate | Transport byte bucket | Connection | `ordered_byte_rate_overrun` |
| 3 | A payload that does not decode as its message | Session routine | Connection | `tx-relay: malformed frame` |
| 4 | A second `Hello` in a session | Machine, `HelloTwice` | Connection | `tx-relay: protocol violation` |
| 5 | A `Hello` outside the table's limits | Machine, `BadHello` | Connection | `tx-relay: protocol violation` |
| 6 | A `GetTxs` before the peer's `Hello` | Machine, `NoHelloFirst` | Connection | `tx-relay: protocol violation` |
| 7 | A `GetTxs` for an id this node is still serving the peer | Machine, `RequestedTwice` | Connection | `tx-relay: id requested twice` |
| 8 | A `GetTxs` past the requests this node's `Hello` serves, counted as the `GetTxs` rule says | Machine, `TooManyRequests` | Connection | `tx-relay: too many requests` |
| 9 | A `Tx` or `NotFound` that answers no outstanding request | Machine, `Unrequested` | Connection | `tx-relay: protocol violation` |
| 10 | A `Tx` of another size than announced | Machine, `WrongSize` | Connection | `tx-relay: protocol violation` |
| 11 | A `Tx` that does not hash to the requested id | Machine, `WrongId` | Connection | `tx-relay: protocol violation` |
| 12 | A `Tx` body that does not decode as one transaction | Machine, `Undecodable` | Connection | `tx-relay: undecodable transaction` |
| 13 | A body that earned a ban | Machine, `Ban` | Every session of the supplier | `tx-relay: banned transaction` |
| 14 | A body that earned a second cooldown | Machine, `RepeatedCooldown` | Every session of the supplier | `tx-relay: repeated cooldown` |
| 15 | A body that earned a cooldown while the cooldown table is full | Machine, `CooldownsFull` | Every session of the supplier | `tx-relay: cooldown table full` |
| 16 | A stall: a request left unanswered for a deadline past the one it missed, or a peer that stopped reading until one of this node's writer queues filled or a write passed the transport's write deadline | Machine | The session, and the peer's next sessions are refused for 180 seconds, block sync's no-progress cooldown. The connection, in the session that park lets in afterwards or when the park table is full. | None for the session. `tx-relay: unanswered request` or `tx-relay: peer stopped reading` for the connection. |

Three rules are also stated where they bound without closing. The `Hello` row's cadence records an
overrun and forwards the frame, so row 4 alone closes a second `Hello`. The `GetTxs` row's
`max_in_flight` of 16 sizes the stream's budget, and no transport check counts the requests, so
row 8 alone closes one past it. No response precheck runs on these streams, so the transport admits
every `Tx` and `NotFound` header, and row 9 alone closes an answer to nothing. A stall is not a
charge.

- **Cadence**
  - `Hello`: capacity = 3, refill = 1 message / 300 seconds
  - on_empty = record and forward (exhaustion is not a violation)
- **Byte rate**
  - `Have`: 256,000 payload bytes a second, an opening allowance of 608,000 bytes (8,000
    entries) and a sender allowance of 512 KiB, all provisional. The receiver's depth adds the
    stream receive window this node granted on the connection.
  - The sender sends new ids at once and folds new ones into the frame it holds only while it
    waits for the rate, so it batches only under load. It keeps one `Have` unwritten at most,
    about 78 KB, which with 64 KiB of write-ahead keeps it within the allowance.
  - on_empty = close the connection (`ordered_byte_rate_overrun`), row 2
- **Capacity**
  - requester: ids requested or awaiting a verdict per peer within a window that starts at 5,
    grows by one on each admitted body while full, up to what the peer's `Hello` serves, and
    halves when requests miss their deadlines. A `NotFound` for a fetch that still holds its
    reservation, or any verdict but an admission, takes one off a window above 5, so each slot a
    peer holds above 5 costs an admitted body. Its requests also stay within 10,000,000 announced
    bytes, five of the largest, so a deadline never stretches past what 5 requests allow. Then
    the node-wide 500 undecided transactions the pool core holds
  - requester's pending ids: at most 8,000 per session. Past 256 in a session, an id is taken
    while sessions hold fewer than 64,000 pending records, or, if no session holds it yet, fewer
    than 128,000, all provisional. A record counts until its session drops it. Ids a session
    keeps before its `Hello` or the go count only against its own 8,000. The rest is dropped,
    never a violation
  - receiver: at most the requests its `Hello` serves, and one more closes, as row 8 says. Each
    request waits on its data writer as an id, and the writer builds the body from the pool as it
    is when it reaches it, so the data stream's output share bounds the bytes queued to the peer,
    plus one body being built.
  - per-connection receive and output shares: 4 MiB for the data stream and 64 KiB for the state
    stream, both provisional

`tx-relay` is the only path that moves transactions between Zakura peers. A session counts as
live once `tx-relay` holds a view of the pool, and stops when the session ends or the pool stops.

### Block sync successor (planned)

A successor version should identify each request with a receiver-chosen nonzero request ID and name
each requested body by header hash. Every body and terminal response must echo the request ID. Those
fields would remove the regulated height-range overlap restriction and bind each body to the header
chain that the requester selected.

This section is non-normative. The successor message set, encoding, caps, reservation rules, and
work bounds remain unspecified. Version 3 above only negotiates regulation of the existing
height-range encoding. A later successor with request IDs and hash-addressed bodies MUST NOT be
advertised until a separate change defines its complete wire contract.

## Parameters to validate

Wire caps and reservation identities follow from message encodings. Policy values remain candidates
while this specification has first-draft status. Implementations MUST obtain the following evidence
before enforcing those values:

| Parameters | Required evidence |
| --- | --- |
| Cadence capacities, refill rates, and discovery request intervals | Initial and periodic exchanges, summary renewal before expiry, configurable refreshes, and buffered arrivals after pauses; flood rejection without rejecting conformant bursts |
| Execution slots, inflight commitments, retained-result and output bounds | CPU, lock, storage, and memory measurements at the maximum admitted peer count; continuous serving and repeated unavailable-range requests |
| Header credit, cursor-ring size, and grant minimum | Open, grant, close, crossing updates, reorganization, credit exhaustion, and control floods at the minimum grant while data output is blocked, and throughput at the target round-trip time |
| Header sync `Status` interval | Reorganization recovery after `SubscriptionSuperseded` at the one-second floor and at any longer candidate |
| Incomplete-frame retention and transport windows | Partial-frame tests, intentional read pauses, non-reading peers, existing-credit accounting, and independent stream progress |

The [header sync plan](../design/property-testing-header-sync.md#measured-evidence) records the
measurements for header sync's two rows.

## Conformance tests

The implementation MUST provide focused checks for the following properties. It MAY use existing
unit, property, synthetic-peer, and transport test infrastructure. A new declaration framework,
universal panic-recovery suite, and exhaustive model explorer are not prerequisites.

1. Every supported message kind has legal boundary cases, canonical round trips, exact decoding,
   payload caps, and decoded-allocation checks. Deterministic cases MUST cover every kind and rule;
   random generation MUST NOT provide the only coverage.
2. Cadence checks cover announcements and discovery requests, including initial sends, periodic
   refreshes, unchanged messages, configured sender intervals, floods, and buffered bursts after
   transport stalls or local pauses. Conformant sequences MUST NOT produce `Disconnect`.
3. Reservation tests cover unsolicited, duplicate, mismatched, and reordered responses; local work
   reassignment; finality changes; completion; and connection closure. Local scheduler actions MUST
   NOT revoke response authorization.
4. Subscription tests cover open, grant, close, exhausted credit, crossing updates and terminal
   outcomes, bounded cursor history, and control processing while output is blocked. Each page
   MUST consume the exact header and byte credit of its subscription.
5. Fuzz and property tests check decoder panics, trailing-byte acceptance, and allocation-bound
   violations over bounded payloads. These checks do not require universal runtime panic recovery.
6. Capacity tests saturate workers and output buffers and verify that new response work stops.
   They check resource release, ordinary local failures, blocked storage operations, and connection
   churn. A cancelled waiter MUST NOT release a slot still used by its underlying operation.
7. Real-transport tests show that paused reads fill bounded QUIC receive buffers and stop further
   data after existing credit is exhausted. Capacity release resumes processing. Tests MUST cover
   simultaneous bidirectional serving and required control progress, including on one connection.
8. Load tests check aggregate CPU, memory, execution, and protocol-state bounds across admitted
   peers. They cover continuous useful serving and repeated empty responses. Available capacity
   MUST NOT wait for a serving-rate refill timer.
9. Discovery tests cover repeated valid `Hello` records, expiry, sequence checks, empty `Services`
   clearing live state, and unchanged summaries renewing validity. Honest regtest exchanges MUST
   produce no protocol-violation result.

Tests MUST state scheduling assumptions and finite progress bounds where they assert progress.
Optional traces MUST bound their logging and storage costs. Generated tests search for failures;
they do not prove all executions correct. The [testing design](../design/property-testing.md),
[`GetBlocks` checks](../design/property-testing-block-sync-infrastructure.md), and
[header sync checks](../design/property-testing-header-sync.md) describe the implementation scope.

## Reference implementations

Every link below pins commit
[`f892b9074002a04a678ef2365ec7658795796572`](https://github.com/zakura-core/zakura/tree/f892b9074002a04a678ef2365ec7658795796572)
on `main`.

[record-verify]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L286
[record-import]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L3882
[record-bounds]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L3917
[query-fields]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L3939
[get-services]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L3968
[services-validate]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L3972
[summary-envelope]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L3985
[services-peer-binding]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L1875
[service-id]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/discovery/protocol.rs#L4042
[hs-decode]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/header_sync/wire.rs#L675
[hs-payload-size]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/header_sync/wire.rs#L999
[hs-driver]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakurad/src/commands/start/zakura/header_sync_driver.rs#L635
[prepare-headers]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-header-chain/src/validation/prepare/pipeline.rs#L85
[context-free]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-header-chain/src/validation/context_free/mod.rs
[check-block]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-consensus/src/checkpoint.rs#L651
[block-check]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-consensus/src/block/check.rs
[bs-decode]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/block_sync/wire.rs#L116
[bs-count]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/block_sync/wire.rs#L230
[bs-block-len]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/block_sync/wire.rs#L253
[bs-expected-hash]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/block_sync/peer_routine.rs#L1437
[bs-window]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/block_sync/state.rs#L333
[bs-config]: https://github.com/zakura-core/zakura/blob/f892b9074002a04a678ef2365ec7658795796572/crates/zakura-network/src/zakura/block_sync/config.rs

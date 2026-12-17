# 02 — Control handshake, service sessions and message regulation specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/02](../../design/p2p/02-handshake-sessions-and-regulation.md).

## 1. Scope

This document specifies everything between an authenticated QUIC connection and the messages of a service:

- the wire primitives that every spec uses;
- the control stream, the stream prelude and the frame;
- the control handshake that negotiates capabilities and limits;
- the legacy TCP `p2pv2up` messages that lead a legacy peer to a native connection;
- sessions: how a node opens, assembles, resolves, reopens and retires them;
- message regulation: the five message roles, the checks a receiver runs on each frame, and the obligations of a sender;
- admission and resource limits: per-address limits, handshake cadence, duplicate connections, the peer memory budget and the connection count it funds;
- QUIC close and reset codes, the `CONN_CLOSE_*` and `REG_CLOSE_*` close rows, and neutral close causes.

This document relies on:

- [01](01-quic-transport-and-identity.md) for QUIC, TLS, ALPN selection, `NodeId`, QUIC Retry and the admission rules that the QUIC endpoint applies itself;
- [00](00-architecture-and-registry.md) for the ALPN string, the protocol version, capability bits, stream kinds and versions, service IDs, local send priorities and the stack-wide glossary.

This document does not cover:

- the streams, messages and close rows of each service (see [03](03-reactor-discovery.md), [04](04-reactor-header-sync.md), [05](05-reactor-block-sync.md), [06](06-reactor-tx-relay.md) and [07](07-reactor-bpv1.md));
- Miner Mesh preferred places (see [08](08-overlay-miner-mesh.md));
- the upgrade handoff deadline and outcomes, the upgrade dial, liveness refresh and unconditional peers of a dual-stack node (see [09](09-node-integration-and-dual-stack.md), section "Dual stack");
- unmerged work (see [10](10-appendix-reserved-and-unmerged.md)).

## 2. Terms

Stack-wide terms are in [00](00-architecture-and-registry.md), including opener, acceptor, layout, frame cap, message table, receive share, output share, peer memory budget, header check, session slot, connection slot, QUIC connection slot, handshake slot, inbound share, outbound reserve, collision winner, reset code, close code, credit window and per-host admission limit.
This document adds these terms.

| Term | Definition |
|---|---|
| **member** | One stream of a session. |
| **offer** | The member streams that an opener sends for one session, before the acceptor has all of them. |
| **wire ID** | A nonzero `u64le` that the opener writes after the prelude of every member of a multi-stream offer, so that the acceptor can group them. |
| **negotiated mask** | The capability bits that both ends of a connection support, as the control handshake fixes them. |
| **negotiated limits** | The `Limits` values that the control handshake fixes for a connection. |
| **metered epoch** | The instant just before a node writes its half of the control handshake: the initiator's `Hello` or the responder's `Ack`. |

## 3. Wire primitives

Every spec uses these encodings.
Integers are little-endian unless a row says otherwise.

| Name | Size | Encoding |
|---|---:|---|
| `u8` | 1 | Unsigned byte. |
| `u16le`, `u32le`, `u64le` | 2, 4, 8 | Unsigned little-endian integer. |
| `bool` | 1 | `0` is false and `1` is true. Any other value is a decode error. |
| `height` | 4 | `u32le` block height. A value above 2,147,483,647 is a decode error. A sender MUST NOT encode such a value. |
| `BlockHash` | 32 | Block hash in Zcash internal byte order. |
| `[u8; N]` | N | Fixed-size byte string. |
| `CompactSize` | 1, 3, 5 or 9 | Bitcoin variable-length integer, see the rules below. |
| `List<T, MIN, MAX>` | var | `CompactSize` count in `MIN..=MAX`, then that many `T` items. |
| `List16<T, MIN, MAX>` | var | `u16le` count in `MIN..=MAX`, then that many `T` items. |
| `Bytes16<MAX>` | var | `u16le` length in `0..=MAX`, then that many bytes. |
| `Option<T>` | var | `u8` flag `0` (absent) or `1` (present, followed by `T`). Any other flag is a decode error. |

`CompactSize` rules:

1. A value in `0..=252` is one byte holding the value.
2. A value in `253..=65,535` is `0xFD` then `u16le`.
3. A value in `65,536..=4,294,967,295` is `0xFE` then `u32le`.
4. A larger value is `0xFF` then `u64le`.
5. A sender MUST use the shortest encoding.
6. A decoder MUST reject a value that a shorter encoding could hold.

`List<T, MIN, MAX>` decoding, in this order:

1. Read the `CompactSize` count.
2. Reject a count outside `MIN..=MAX`.
3. Reject a count larger than the remaining payload bytes divided by the smallest encoding of `T`.
4. Only then allocate room for the items and decode them.

Every `T` used in a list has a smallest encoding of at least 1 byte, so step 3 bounds the allocation by the payload.
`List16<T, MIN, MAX>` decodes in the same order, with a `u16le` count in step 1.

`Bytes16<MAX>` decoding rejects a length above `MAX` before it reads the bytes.
A zero length decodes.
Each field that uses `Bytes16` states whether a validation step rejects an empty value.

Message payload decoding:

1. A decoder MUST reject a payload that has bytes left after the last field.
2. Each message type has inclusive payload length bounds in its row. A sender MUST NOT send a payload outside them. The header check rejects a payload below the minimum and a frame above the cap that the maximum sets (see the frame in section 4).

## 4. Frames and stream preludes

### 4.1 Control stream encoding

Purpose: carry the two control handshake messages.
Role: none. The control stream has no message table and no frames.

The control stream is the first bidirectional stream that the initiator opens on a connection.
It carries no stream prelude and no frames.
Each side writes one control message on it:

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `len` | `u32le` | Length of `payload`. `1..=16,384`. |
| 4 | var | `payload` | bytes | A `Hello` from the initiator or an `Ack` from the responder. |

Sender rules:

1. A sender writes `len`, then `payload`, then finishes its send direction with FIN.

Receiver rules (in check order):

1. `len` is `0` or above 16,384 → close the connection with close code `0`.
2. The payload does not arrive in time (see the control handshake deadline in section 5.1) → close the connection with close code `0`.

The receiver checks `len` before it allocates the payload buffer.

### 4.2 Stream prelude

Every stream other than the control stream starts with a stream prelude.
The node that opens the stream writes the prelude.
The node that accepts the stream writes no prelude.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `magic` | `[u8; 4]` | `"ZKST"` (`5A 4B 53 54`). |
| 4 | 2 | `stream_kind` | `u16le` | A stream kind from the 00 registry. |
| 6 | 2 | `stream_version` | `u16le` | A version of `stream_kind` from the 00 registry. |
| 8 | 1 | `has_request_id` | `u8` | `0` for a persistent stream. `1` for a request/response stream. Any other value is a decode error. |
| 9 | 8 | `request_id` | `u64le` | Present only when `has_request_id` is `1`. |
| 9 or 17 | 4 | `max_frame_bytes` | `u32le` | The opener's frame cap for frames it receives on this stream. MUST be above 8. |
| 13 | 8 | `wire_id` | `u64le` | Present only for a member of a multi-stream layout. MUST be nonzero. Single-stream layouts omit it. |

A persistent prelude is 13 B, or 21 B with a wire ID.
No current service registers a request/response stream kind, so every conformant prelude has `has_request_id = 0`.

Sender rules:

1. The opener sets `max_frame_bytes` to its own inbound frame cap for the stream (see section 4.3).
2. For a multi-stream layout, the opener picks one random nonzero wire ID per offer and writes it after the prelude of every member.
3. The opener writes the prelude and wire ID before any frame.

Example (discovery stream kind 4, version 2, persistent, `max_frame_bytes = 307,242`): `5a4b535404000200002ab00400`.

### 4.3 Frame

Every message on a stream other than the control stream travels in one frame.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 2 | `message_type` | `u16le` | A message type from the stream kind's message table. |
| 2 | 2 | `flags` | `u16le` | MUST be `0`. No message defines a flag. |
| 4 | 4 | `payload_len` | `u32le` | Length of `payload`. |
| 8 | var | `payload` | bytes | The message. |

A frame occupies `8 + payload_len` bytes.

Frame caps on one stream:

- **inbound cap** (both ends, for frames they read): `min(negotiated max_frame_bytes, the stream kind's frame cap, negotiated max_message_bytes + 8)`.
- **opener's outbound cap**: `min(negotiated max_frame_bytes, the stream kind's frame cap)`.
- **acceptor's outbound cap**: `min(negotiated max_frame_bytes, the stream kind's frame cap, the prelude's max_frame_bytes)`.

The stream kind's frame cap is in its reactor spec.
A row's largest frame, `payload max + 8`, never exceeds the stream kind's frame cap.

Worked example: if negotiated `max_frame_bytes = 4,096`, stream kind frame cap = `4,096`, negotiated `max_message_bytes = 100`, and the opener's prelude advertises `max_frame_bytes = 80`, then both ends enforce an inbound cap of `min(4,096, 4,096, 108) = 108 B`, the opener's outbound cap is `4,096 B` (with payload still bounded by `max_message_bytes = 100 B`), and the acceptor's outbound cap is `min(4,096, 4,096, 80) = 80 B`.

Sender rules:

1. A sender MUST NOT send a frame above its outbound cap.
2. A sender MUST NOT send a payload above the negotiated `max_message_bytes`.
3. A sender MUST NOT send a message type that the stream kind's table does not list, or a payload outside its row's bounds.
4. A sender MUST NOT end its send direction with FIN in the middle of a frame.

The receiver rules for frames are in section 8.

### 4.4 Inbound stream setup

A node accepts streams on a registered connection one at a time: it does not accept the next stream until the current one has finished the checks below.
The acceptor runs these checks in order.

1. The streams open on the connection, in both directions, already number the negotiated `max_open_streams` → reset the stream with code `1`.
2. The connection's stream-open bucket is empty (see per-connection limits in section 9.9) → reset with code `3`. The acceptor charges the bucket before it reads the prelude.
3. The prelude does not arrive, is truncated, has the wrong magic or has a `has_request_id` value other than `0` or `1` → reset with code `2`. The acceptor allows 3 s for each of these reads: the first 9 bytes, the request ID, and `max_frame_bytes`.
4. `(stream_kind, stream_version)` names no registered stream → reset with code `5`.
5. The stream's capability bit is not in the negotiated mask → reset with code `5`.
6. The stream is persistent and is not a member of the layout that section 7.1 selects for its service → reset with code `5`.
7. A persistent stream carries a request ID → reset with code `2` and close the connection with `CONN_CLOSE_14`.
8. A request/response stream carries no request ID → reset with code `2` and close the connection with `CONN_CLOSE_15`.
9. `max_frame_bytes` is 8 or less → reset with code `2` and close the connection with `CONN_CLOSE_16`.
10. The service's open mode does not allow the peer to open it (see section 7.2) → reset and stop the stream with code `2` and close the connection as a neutral close (`IncompatibleConfiguration`).
11. The layout has more than one member and the wire ID does not arrive within 3 s → reset and stop the stream with code `2`.
12. Session assembly refuses the member (see section 7.4).

## 5. Control handshake

### 5.1 Sequence and deadlines

1. The initiator opens the control stream after TLS completes.
2. The initiator writes `Hello` and finishes its send direction.
3. The responder reads and validates `Hello`.
4. The responder writes `Ack` and finishes its send direction.
5. The initiator reads and validates `Ack`.
6. Each side registers the connection (see duplicates in section 9.5).

Deadlines:

- The responder allows 10 s from the moment its QUIC endpoint admitted the connection attempt, so TLS and the control exchange share one 10 s deadline.
- The initiator allows 10 s from the moment it starts the control exchange.
- Each side bounds every single read and write by the same 10 s.

A failed control handshake has no rejection message.
The responder closes the connection with close code `0` when `Hello` fails any check.
The initiator closes the connection with close code `0` when `Ack` fails any check.

Both `Hello` and `Ack` name the protocol version that the connection's ALPN selected.
The ALPN string `p2p-v2/N` carries version `N`.
This release supports version 5 only, so the protocol version is `5` (see the registry in [00](00-architecture-and-registry.md)).

### 5.2 `Limits`

`Limits` is a 16-byte structure that `Hello` and `Ack` carry.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `max_frame_bytes` | `u32le` | Above 8 and at most the receiver's local `max_message_bytes` ceiling (4,194,304). |
| 4 | 4 | `max_message_bytes` | `u32le` | `1..=4,194,304`. |
| 8 | 2 | `max_open_streams` | `u16le` | `1..=1,024`. |
| 10 | 2 | `max_inbound_queue_depth` | `u16le` | `1..=4,096`. |
| 12 | 4 | `idle_timeout_millis` | `u32le` | `1..=600,000`. |

A receiver that finds any field outside its range fails the handshake.

### 5.3 `Hello` (initiator to responder)

Purpose: offer capabilities and limits, and bind the connection to one network, one chain and one identity.
Role: none (control message).

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 8 | `magic` | `[u8; 8]` | `"ZAKCTRL\0"`. |
| 8 | 2 | `control_version` | `u16le` | `1`. |
| 10 | 2 | `protocol` | `u16le` | The ALPN-selected protocol version. |
| 12 | 1 | `handshake_path` | `u8` | `1` (native). Value `0` is reserved. Any other value is a decode error. |
| 13 | 1 | `role` | `u8` | `1` (initiator). Value `2` names the responder. Any other value is a decode error. |
| 14 | 4 | `network_id` | `u32le` | A network code from section 5.6. Any other value is a decode error. |
| 18 | 32 | `chain_id` | `[u8; 32]` | See section 5.6. |
| 50 | var | `node_id` | `Bytes16<128>` | The sender's `NodeId`, 32 bytes. |
| 52+N | 32 | `peer_nonce` | `[u8; 32]` | Random. |
| 84+N | 32 | `initiator_upgrade_nonce` | `[u8; 32]` | All zero. |
| 116+N | 32 | `responder_upgrade_nonce` | `[u8; 32]` | All zero. |
| 148+N | 32 | `upgrade_transcript` | `[u8; 32]` | All zero. |
| 180+N | 8 | `capabilities` | `u64le` | Every capability bit the sender supports now. |
| 188+N | 8 | `required_channels` | `u64le` | `0`. |
| 196+N | 16 | `limits` | `Limits` | The sender's initial limits. |

`N` is the length of `node_id`, so a `Hello` with a 32-byte `NodeId` is 244 B.
A receiver ignores bytes after `limits`, so later control versions may append fields.

Sender rules:

1. The initiator fills a fresh random `peer_nonce` for each connection.
2. The initiator offers in `capabilities` the bits of every service it runs now (see the capability bits in [00](00-architecture-and-registry.md)).
3. The initiator sends its local ceilings as `limits`, with `idle_timeout_millis` one millisecond below its QUIC idle timeout (149,999 at the default 150 s).

Receiver rules (in check order; every failure closes the connection with close code `0`):

1. `magic` is wrong.
2. `control_version` is `0`.
3. `protocol` differs from the ALPN-selected version.
4. `handshake_path` is not `1`.
5. `role` is not `1`.
6. `network_id` differs from the responder's.
7. `chain_id` differs from the responder's.
8. `node_id` differs from the peer's current full `NodeId` that TLS authenticated. An earlier `NodeId` does not satisfy this check.
9. `capabilities` lacks a bit that the responder requires. This release requires none.
10. `required_channels` has a bit that the responder does not support. This release supports none, so any nonzero value fails.
11. A `limits` field is outside its range in section 5.2.
12. A nonce or the transcript is not all zero.

### 5.4 `Ack` (responder to initiator)

Purpose: fix the negotiated mask and the negotiated limits.
Role: none (control message).

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 8 | `magic` | `[u8; 8]` | `"ZAKACK\0\0"`. |
| 8 | 2 | `control_version` | `u16le` | `1`. |
| 10 | 2 | `protocol` | `u16le` | The ALPN-selected protocol version. |
| 12 | 32 | `peer_nonce` | `[u8; 32]` | Random. |
| 44 | 32 | `remote_peer_nonce` | `[u8; 32]` | The `Hello`'s `peer_nonce`. |
| 76 | 8 | `accepted_capabilities` | `u64le` | `Hello.capabilities` AND the responder's supported bits. |
| 84 | 8 | `accepted_channels` | `u64le` | `Hello.required_channels` AND the responder's supported channels, which is `0`. |
| 92 | 16 | `accepted_limits` | `Limits` | See sender rule 2. |

An `Ack` is 108 B.
A receiver ignores bytes after `accepted_limits`.
The `Ack` carries no network, chain or identity field: the responder sends an `Ack` only after `Hello` passed every check, and TLS already authenticated the responder.

Sender rules:

1. The responder sends `Ack` only after `Hello` passes every receiver rule in section 5.3.
2. The responder sets each of the first four `accepted_limits` fields to the smaller of the `Hello` value and its own local value, and sets `idle_timeout_millis` to the smaller of the `Hello` value and its own initial idle timeout.

Receiver rules (in check order; every failure closes the connection with close code `0`):

1. `magic` is wrong or `control_version` is `0`.
2. `protocol` differs from the ALPN-selected version.
3. `remote_peer_nonce` differs from the initiator's `peer_nonce`.
4. `accepted_capabilities` has a bit that the initiator did not offer.
5. An `accepted_limits` field is outside its range in section 5.2.
6. An `accepted_limits` field is above the value the initiator sent in `Hello`.

### 5.5 Negotiation results

- The negotiated mask is `accepted_capabilities`. Both sides use it for the life of the connection.
- Each side derives its negotiated limits from `accepted_limits`. It caps each field at its own local value, with a floor of 1. It caps `idle_timeout_millis` at one millisecond below its own QUIC idle timeout.
- Section 9.6 covers a change of the bits a node offers.

### 5.6 Network codes, chain ID and private cohorts

The **network code** is a `u32le` that names the network a node runs.
The control handshake, the `p2pv2up` messages and discovery records (see [03](03-reactor-discovery.md)) use it.

| Code | Network |
|---:|---|
| `1` | Mainnet |
| `2` | The default Testnet |
| `3` | Regtest |
| `4` | Any other configured test network, or a private cohort |

A decoder rejects any other code.

The **chain ID** is 32 bytes:

- A node outside a private cohort uses its network's genesis block hash, in Zcash internal byte order.
- A node in a private cohort with tag `T` uses network code `4` and chain ID `BLAKE2b-256(personalization "zebra-zk-cohort1", genesis_hash || UTF-8 bytes of T)`, where `genesis_hash` is the real genesis hash of the network it runs. Only nodes with the same tag and genesis hash then match. Consensus rules do not change.

### 5.7 Limits that the connection's services need

After the handshake and before it serves the connection, each side checks that the negotiated limits can carry the negotiated services.
A peer that advertises smaller limits gets a close.

1. Before registration: the member streams of the selected layouts (section 7.1) of the negotiated services that want a session with this peer outnumber the negotiated `max_open_streams` → close the connection with close code `1`.
2. Before registration: the negotiated `max_inbound_queue_depth` is below `m × s` → close the connection with close code `1`. Here `s` is the number of member streams of all selected layouts, and `m` is 2 when any of those streams has a message table and 1 otherwise.
3. When the node starts serving the connection, it runs rules 1 and 2 again. This time rule 1 counts only the member streams of the sessions that this node opens now. A failure closes with close code `1` and records a neutral close with cause `IncompatibleConfiguration`.

With all seven current stream kinds negotiated, a peer needs `max_open_streams >= 7` and `max_inbound_queue_depth >= 14`.

## 6. Legacy TCP upgrade messages

### 6.1 When nodes exchange them

Two nodes that meet over legacy TCP move to a native connection when both run the v2 stack.

1. Both nodes complete the legacy `version` and `verack` exchange.
2. The upgrade starts when the local node runs the v2 stack and the peer's `version` message sets the `NODE_P2P_V2` service bit (bit 24; see the legacy service bits in [00](00-architecture-and-registry.md)).
3. The node that opened the TCP connection (the TCP initiator) sends `Init`.
4. The TCP responder answers with `Accept` or `Reject`.
5. After `Accept`, the TCP initiator dials the responder's native address over QUIC. That connection runs the native control handshake of section 5, with `handshake_path = 1`.

The handoff deadline, the handoff outcomes, the upgrade dial and the legacy address-book refresh are in [09](09-node-integration-and-dual-stack.md).

### 6.2 Message encoding

Each upgrade message travels as one legacy Zcash message with command `"p2pv2up"` (the 12-byte command field `70 32 70 76 32 75 70 00 00 00 00 00`).
The payload is at most 4,096 B.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `discriminator` | `u8` | `1` `Init`, `2` `Accept`, `3` `Reject`. Any other value is a decode error. |
| 1 | var | `body` | | The message below. A decoder rejects bytes after the body. |

### 6.3 `Init` (TCP initiator to TCP responder)

Purpose: offer a native connection and the address to dial.
Role: none (legacy TCP message).

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 8 | `magic` | `[u8; 8]` | `"ZAKURA1\0"`. |
| 8 | 2 | `prelude_version` | `u16le` | `1`. |
| 10 | 2 | `protocol_min` | `u16le` | Lowest native protocol version the sender supports: `5`. |
| 12 | 2 | `protocol_max` | `u16le` | Highest: `5`. |
| 14 | 4 | `network_id` | `u32le` | As in `Hello`. |
| 18 | 32 | `chain_id` | `[u8; 32]` | As in `Hello`. |
| 50 | 8 | `capabilities` | `u64le` | The sender's supported capability bits. |
| 58 | 8 | `local_legacy_nonce` | `u64le` | The nonce of the sender's own legacy `version` message. |
| 66 | 8 | `remote_legacy_nonce` | `u64le` | The nonce of the peer's legacy `version` message. |
| 74 | 32 | `upgrade_nonce` | `[u8; 32]` | Random. |
| 106 | var | `node_id` | `Bytes16<128>` | The sender's `NodeId`. Not empty. |
| var | var | `direct_addresses` | `List16<Bytes16<512>, 0, 8>` | Each entry is the UTF-8 text of an IP socket address, such as `203.0.113.5:8234` or `[2001:db8::1]:8234`. No entry is empty. |
| var | var | `relay_hint` | `Option<Bytes16<512>>` | A sender writes flag `0` (absent). A receiver accepts a present hint and ignores it. |
| var | 4 | `max_control_frame_bytes` | `u32le` | `1..=1,048,576`. |
| var | 2 | `max_open_streams` | `u16le` | `1..=1,024`. |

### 6.4 `Accept` (TCP responder to TCP initiator)

Purpose: accept the upgrade and give the address to dial.
Role: none (legacy TCP message).

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 8 | `magic` | `[u8; 8]` | `"ZAKURA1\0"`. |
| 8 | 2 | `prelude_version` | `u16le` | `1`. |
| 10 | 2 | `selected_protocol` | `u16le` | See responder rule 4 in section 6.6. |
| 12 | 4 | `network_id` | `u32le` | As in `Hello`. |
| 16 | 32 | `chain_id` | `[u8; 32]` | As in `Hello`. |
| 48 | 8 | `capabilities` | `u64le` | The sender's supported capability bits. |
| 56 | 32 | `initiator_upgrade_nonce` | `[u8; 32]` | The `Init`'s `upgrade_nonce`. |
| 88 | 32 | `responder_upgrade_nonce` | `[u8; 32]` | Random. |
| 120 | 8 | `local_legacy_nonce` | `u64le` | The nonce of the sender's own legacy `version` message. |
| 128 | 8 | `remote_legacy_nonce` | `u64le` | The nonce of the peer's legacy `version` message. |
| 136 | var | `node_id` | `Bytes16<128>` | As in `Init`. |
| var | var | `direct_addresses` | `List16<Bytes16<512>, 0, 8>` | As in `Init`. |
| var | var | `relay_hint` | `Option<Bytes16<512>>` | A sender writes flag `0` (absent). A receiver accepts a present hint and ignores it. |
| var | 4 | `max_control_frame_bytes` | `u32le` | `1..=1,048,576`. |
| var | 2 | `max_open_streams` | `u16le` | `1..=1,024`. |

### 6.5 `Reject` (TCP responder to TCP initiator)

Purpose: decline the upgrade. The legacy connection stays.
Role: none (legacy TCP message).

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 8 | `magic` | `[u8; 8]` | `"ZAKURA1\0"`. |
| 8 | 2 | `prelude_version` | `u16le` | `1`. |
| 10 | 2 | `reason` | `u16le` | `1..=8`, see below. Any other value is a decode error. |

Reasons: `1` unsupported prelude version, `2` incompatible protocol, `3` wrong network, `4` wrong chain, `5` missing required capability, `6` resource limit, `7` already connected, `8` temporarily unavailable.
A responder in this release always sends `8`.
A receiver treats every reason the same way.

### 6.6 Rules for each side

Common rules:

1. While it waits for an upgrade message, a node reads at most 4 legacy messages. It ignores other messages among them. When none of the 4 is a `p2pv2up` message, the node keeps the legacy connection.
2. A `p2pv2up` payload that fails to decode → the node closes the legacy TCP connection.
3. A well-formed upgrade message of an unexpected variant → the node keeps the legacy connection.

Static checks on a received `Init` or `Accept` (in order):

1. `magic` is wrong or `prelude_version` is not `1`.
2. `network_id` differs from the receiver's.
3. `chain_id` differs from the receiver's.
4. `capabilities` lacks a bit the receiver requires. This release requires none.
5. `node_id` is empty, a `direct_addresses` entry is empty, or `relay_hint` is present and empty.
6. `max_control_frame_bytes` or `max_open_streams` is outside its range.

Responder rules (TCP responder):

1. No `Init` among the first 4 messages, or a well-formed message other than `Init` → send `Reject` and keep the legacy connection.
2. `Init` fails a static check → send `Reject` and keep the legacy connection.
3. `Init.local_legacy_nonce` differs from the nonce in the peer's `version` message, or `Init.remote_legacy_nonce` differs from the responder's own `version` nonce → send `Reject` and keep the legacy connection.
4. The responder selects `min(its protocol_max, Init.protocol_max)`. When that value is below either side's minimum, or either range has `max < min` → send `Reject` and keep the legacy connection.
5. Otherwise the responder sends `Accept` and waits for the native connection from the initiator to register.

Initiator rules (TCP initiator):

1. `Reject`, a well-formed message other than `Accept`, or no upgrade message among the first 4 → keep the legacy connection.
2. `Accept` fails a static check → keep the legacy connection.
3. `Accept.local_legacy_nonce` differs from the peer's `version` nonce, or `Accept.remote_legacy_nonce` differs from the initiator's own → keep the legacy connection.
4. `Accept.initiator_upgrade_nonce` differs from the `Init`'s `upgrade_nonce` → keep the legacy connection.
5. `Accept.selected_protocol` differs from the initiator's own `protocol_max` → keep the legacy connection. `Accept` does not carry the responder's range, so the initiator cannot repeat responder rule 4. An initiator therefore upgrades only when the responder's `protocol_max` is at least its own. In this release both are `5`.
6. `node_id` is not 32 bytes, or no `direct_addresses` entry parses as a socket address → keep the legacy connection.
7. Otherwise the initiator dials the parsed addresses over QUIC and expects the remote `NodeId` to equal `node_id`. It ignores entries that do not parse.

When the native connection registers, or when it turns out to duplicate an existing native connection, both nodes close the legacy TCP connection.

## 7. Sessions

### 7.1 Layouts and version selection

- Each service registers one or more layouts, one per version. All member streams of a layout share the service's capability bit.
- For each service whose bit is in the negotiated mask, both ends select the layout whose first stream has the highest version among the layouts whose capability bit is negotiated. Both ends compute the same choice because they see the same mask.
- A node never mixes members of different layouts in one session.
- Each service runs at most one session per connection at a time.

### 7.2 Open modes

Each service declares one open mode in its reactor spec.

- **Initiator only**: only the connection's initiator opens the service's sessions. The responder never opens them. When the responder opens one, the initiator closes the connection as in section 4.4 check 10.
- **Either side**: either end may open a session. Each end opens the service's sessions proactively only when it is the collision winner. The other end accepts them.

### 7.3 Opening a session (opener)

1. The opener opens one stream per member, in layout order, one after another.
2. For each member, the opener writes the prelude and, for a multi-stream layout, the wire ID.
3. The opener allows 10 s for each stream open and 10 s for each prelude write.
4. After it has opened every member, the opener reserves a session slot for the service (local policy).
5. When a step fails, the opener abandons the offer and resets and stops every member it opened with code `1`. Then:
   - When the service has no free session slot, the opener retries that service after its reopen backoff (section 7.6).
   - When another step fails for a session that the opener starts as it begins to serve the connection, the opener closes the connection with close code `1` and records a neutral close with cause `IoFailure`.
   - When another step fails for a reopen, the opener retries after its reopen backoff. The connection stays up.
6. Each end sets the local send priority of each member of an admitted session as the registry in [00](00-architecture-and-registry.md) gives it.
7. The session starts when the opener has opened every member and reserved its slot.

### 7.4 Accepting a session (acceptor)

The acceptor keeps at most one incomplete offer per service.
For each member that passes the stream checks of section 4.4, the acceptor runs these checks in order.

1. The service already has a session that the peer opened, or the acceptor is the collision winner and holds its own session or an open of it in flight → reset and stop the member with code `1`.
2. The service is deferred (by rule 5 or rule 7 below, for 3 s) → reset and stop the member with code `1`.
3. The member is the first of an offer and the service cannot reserve a session slot (local policy) → reset and stop the member with code `1`.
4. The layout has more than one member and the wire ID is `0` → close the connection with `CONN_CLOSE_17`.
5. The member's wire ID differs from the incomplete offer's wire ID → drop the incomplete offer and this member, reset and stop all their streams with code `1`, and defer the service for 3 s. This is not a fault: a conformant opener can open a new offer before the resets of its abandoned offer arrive.
6. The incomplete offer already has a member of this stream kind, or the offer's deadline has passed → close the connection with `CONN_CLOSE_17`.
7. The first member of an offer sets the offer's deadline to 3 s after its arrival. When the deadline passes before the last member arrives, the acceptor drops the offer, resets and stops its members with code `1`, and defers the service for 3 s.
8. When every member has arrived, the session is complete. A single-stream layout completes at its only member.

A fault close under rule 4 or rule 6 also resets and stops the offer's streams with code `1`.

### 7.5 Collisions and unwanted sessions

When the peer's session completes, the acceptor decides it in this order.

1. The acceptor holds its own session or an open of it in flight, and it is the collision winner → it ends the peer's session, so the peer's members see a reset with code `0`. It keeps its own session. _(On a live connection, section 7.4 rule 1 already drops colliding members with reset code `1` before session completion, so this branch is unreachable in production.)_
2. The acceptor holds its own session or an open of it in flight, and it is not the collision winner → it adopts the peer's session. When its own open in flight completes, it resets and stops those members with code `1`. When the acceptor already holds a completed session of its own, the adopted session replaces it, and its own session ends as section 7.6 describes.
3. Otherwise the acceptor asks its service whether it wants a session with this peer now. When it does not, the acceptor refuses the session: it ends the session (reset with code `0`), and the opener may offer it again after its reopen backoff (section 7.6). A refusal is not a park.

A conformant either-side service never collides, because only the collision winner opens.
These rules let two ends recover when both open.

### 7.6 Session end and reopen

- A session ends when any member stream ends. The node then ends every other member.
- A node ends a member with FIN after a graceful drain: both directions of every member have no queued frames left. Otherwise it resets the member with code `0`.
- When a session of a service ends and the connection stays up, the service's designated opener MAY open a new session of that service after a backoff. The designated opener is the connection's initiator for an initiator-only service and the collision winner for an either-side service. It reopens no matter which end opened the session that ended. The backoff is `min(250 ms × 2^min(n, 8), 8 s)`, where `n` counts the backoffs that the designated opener has already scheduled for the service on this connection, from `n = 0`. A session end that leads to a reopen, a failed reopen, and an open that finds no free session slot (section 7.3 rule 5) each schedule one. The count `n` never resets while the connection lives.
- The designated opener reopens only when the service is declared reopenable in its reactor spec and the service wants a session with this peer at that time.
- A service may decline to reopen for the rest of the connection's life. This is a retired service on that connection.
- The other end never reopens.

### 7.7 Stalls

Each service defines what counts as a stall in its reactor spec: a session that holds outstanding work past its liveness deadline while the local side could make progress.

1. On the first stall on a connection, the node retires the session: it resets the session's streams and drops its reservations. It parks the service with this peer for a cooldown that the reactor spec sets. The connection and its other sessions keep running.
2. On a second stall on the same connection, the node closes the connection as a neutral close with cause `StallPolicy`.

Rules 1 and 2 are the default escalation.
A reactor spec may replace them with its own escalation if it keeps three properties: a stall never causes a fault close, the first stall ends only the stalled session, and the record of earlier stalls is connection-scoped or node-scoped (00, section "State scope").
Transaction relay ([06](06-reactor-tx-relay.md)) and block sync ([05](05-reactor-block-sync.md)) use their own escalation. In both, a readmitted session that ends without a stall clears its stall record (06, Appendix B, note 14; 05, Appendix B, note 7). Block sync keeps the first two properties. Transaction relay keeps them too, except that it closes the connection at a first stall when its park table is full ([06](06-reactor-tx-relay.md), section "Stalls and parks").
BPv1 ([07](07-reactor-bpv1.md)) does not meet these properties at this revision: its stall record is session-scoped, and a stalled control write closes the connection at the first stall. 07, Appendix B, describes the difference.

A stall is never a fault, because a slow peer may be conformant.

### 7.8 State that survives a reopen

These items are connection-scoped. A reopen MUST NOT reset them.

- The cadence buckets and byte-rate buckets of section 8. A reopen buys no new burst.
- The reopen count `n` of section 7.6.
- The stall count of section 7.7.
- The first recorded close outcome of the connection.
- The receive and output shares of each stream kind on the connection.

Session-scoped state ends with the session: reservations, commitments, subscriptions and publications, the session's frames in flight and its queue slots.

## 8. Message regulation

### 8.1 Message tables

The reactor spec of every stream kind lists its message table.
A message table and its layout follow these rules.

1. Every row has a message type that appears once in the layout and a name that appears once in the layout.
2. Every row's largest frame, `payload max + 8`, fits the stream kind's frame cap.
3. Every request row has a response row in the layout that ends the exchange. Every response row answers a request or subscription row of the same layout. The two rows may sit on different streams of the layout.
4. A request/response stream forms a layout on its own and carries only request and response rows.
5. Every request row allows at least one exchange in flight.
6. Every cadence has a capacity and refill interval above zero, refills faster than its send interval, and has a capacity of at least `600 s / send_interval + 2` (rounded down before adding 2).
7. Every byte rate has a nonzero rate, and its opening and sender allowances each cover the row's largest payload.
8. Every subscription row sits on a persistent stream, allows at least one live subscription, grants nonzero object and byte credit, and has a cursor history at least as large as its object credit.
9. Every subscription row has a response row that does not end it (the page row) and one that does (the terminal row). The page row's smallest payload fits the byte credit.

### 8.2 Roles

Each row has one role.

| Role | Parameters | Meaning |
|---|---|---|
| announcement | `cadence` | Unsolicited state that the sender pushes at its own pace. |
| metered | `rate` | Unsolicited data charged by payload bytes. |
| request | `max_in_flight`, optional `cadence` | Asks the receiver to do work and answer. |
| subscription | `max_live`, `credit`, `cursor_history`, optional `cadence` | Opens, renews and closes a stream of pushed pages. |
| response | `request` type, `ends_exchange` | Part of the answer to a request or subscription. |

A **cadence** has three values: `capacity` (messages a full bucket admits back to back), `refill_interval` (time to regain one message) and `send_interval` (the shortest gap the sender leaves between two messages of the row).

A **byte rate** has three values: `bytes_per_second`, `opening_allowance` (bytes a sender may send back to back at the start) and `sender_allowance` (paid bytes a sender may hold unwritten).

**Credit** has two values: `objects` and `bytes`.

### 8.3 Header check

A reader runs these checks on every frame, in order.
Steps 1 to 6 run before the reader allocates the payload.

1. Read the first header byte. A persistent stream waits for it without a timeout.
2. Read the other 7 header bytes within the negotiated idle timeout. On a timeout, a reset or FIN, the session ends without a fault.
3. No row on this reader declares `message_type` → close with `REG_CLOSE_2`. A responder end of a request/response stream admits only request rows. The requester end admits only response rows. A persistent reader admits every row of its stream.
4. `flags` is nonzero → close with `REG_CLOSE_3`.
5. `payload_len` is below the row's minimum → close with `REG_CLOSE_4`.
6. The row is a response row and the reservation or subscription check of section 8.7 or 8.8 fails → close with `REG_CLOSE_6`, `REG_CLOSE_7` or `REG_CLOSE_8`.
7. `8 + payload_len` exceeds `min(inbound cap, row payload max + 8)` → close with `REG_CLOSE_1`.
8. The reader takes `8 + payload_len` bytes from the stream kind's receive share. It holds the QUIC flow-control credit for the payload until the service consumes the message. A full share makes the reader wait. It never faults the peer.
9. Read the payload within the negotiated idle timeout. The peer ends the stream with FIN before the payload ends → close with `CONN_CLOSE_18`. The peer resets the stream or the read times out → the session ends without a fault.
10. Charge the row's cadence or byte rate (sections 8.4 and 8.5).
11. Deliver the message to the service, which decodes it under the rules of section 3. Decode failures and domain checks belong to the reactor spec.

Every fault close above also resets the stream: code `2` for steps 3 to 7 and for a FIN inside a frame's payload, code `3` for a byte-rate overrun.

### 8.4 Cadence

The receiver keeps one cadence bucket per `(connection, layout, message type)` for every row that declares a cadence.

1. A bucket starts full at `capacity` and regains one message every `refill_interval`, up to `capacity`.
2. Each frame of the row takes one message from its bucket.
3. An empty bucket never closes the connection. A conformant sender can empty a bucket after a long pause on one stream while sibling streams keep the connection alive.
4. When every row of the stream is paced, the reader waits on an empty bucket until it refills. Then QUIC flow control slows the sender. A row is paced when it is an announcement, a request with a cadence, or a response to a request with a cadence on the same stream.
5. On any other stream, the reader records the empty bucket and delivers the frame. The service limits the work the row causes.
6. While the local reader waits on its own service, it adds one message per `refill_interval` waited to each of the stream's buckets, above `capacity`. A local pause never counts against the sender.

Sender rule: a sender leaves at least `send_interval` between two messages of one row, and keeps at most one message of the row queued and unwritten. A sender replaces a queued message with a newer value of the same row.

### 8.5 Byte rate

The receiver keeps one byte bucket per `(connection, layout, message type)` for every metered row.

1. The bucket's depth is `opening_allowance + sender_allowance + W`, where `W` is the receiver's QUIC stream receive window.
2. The bucket refills at `bytes_per_second + bytes_per_second / 8` (integer division).
3. The bucket holds `opening_allowance` at the receiver's metered epoch and earns bytes from that instant.
4. Each frame of the row takes `payload_len` bytes.
5. A frame that the bucket cannot pay → close with `CONN_CLOSE_18` and reset the stream with code `3`.

Sender rules:

1. The sender keeps one bucket per connection and row, shared by every session of the service on that connection. The bucket has depth `opening_allowance`, starts full no earlier than the end of the sender's control handshake, and refills at `bytes_per_second`. A reopen does not refill it.
2. The sender pays the payload length from its bucket before it hands a frame to the stream, and waits when the bucket cannot pay.
3. The sender holds at most `sender_allowance` paid bytes that it has not yet written to the stream.

A conformant sender never overruns the receiver: every paid byte it has not read sits in the sender's buffers (at most `sender_allowance`) or in the stream window (at most `W`), and the receiver refills faster than the sender.

### 8.6 Requests and commitments

The rules of this section and of section 8.7 apply to the request and response rows of a stream kind whose reactor spec says the transport checks them.
A reactor spec that checks its requests and responses itself says so, and `REG_CLOSE_5` to `REG_CLOSE_9` then never fire on its streams.

A **commitment** opens when a responder admits a request and closes when the request's ending response enters the responder's output queue.

1. The responder counts open commitments per session and request row.
2. The enforced limit is the highest limit the responder has advertised to the peer, clamped to `1..=max_in_flight`. The reactor spec says how and when a responder advertises a limit, and which limit the responder enforces before its first advertisement.
3. Up to the limit, the responder serves normally.
4. Above the limit and up to twice the limit, the responder serves the request and records it. It never acts against the peer.
5. More than twice the limit → close with `REG_CLOSE_5`.

Sender rule: a requester has at most the advertised limit of requests of a row open on a session. A request stays open until the requester receives its ending.

Reason for the margin: the responder closes a commitment before the ending reaches the peer, and the peer may send a new request as soon as it receives the ending. The tally of a conformant requester therefore stays within the limit, and twice the limit leaves room for every ending in transit.

Every admitted request ends with one ending response.
A responder that fails locally sends the reactor's failure ending and keeps the connection.

### 8.7 Responses and reservations

A **reservation** is a requester's record of one request it sent.
A requester creates the reservation before it sends the request.
Each reservation has a response cap from its reactor spec: the number of frames before the ending, and the payload bytes of every frame including the ending.

A reservation ends when its ending arrives or the session ends.
A requester also removes the reservation of a request whose frame it has not started to write, because the responder never receives that request.
Once the frame has started to be written, the reservation has no timeout: a local timeout or a local loss of interest never removes it, and frames for it keep arriving and pass the checks.

Header-check rules for a response frame (section 8.3 step 6):

1. No live reservation for the row's request type → close with `REG_CLOSE_6`.
2. `payload_len` exceeds the remaining bytes of every live reservation of that request type → close with `REG_CLOSE_7`.
3. The frames and bytes that the reader has queued and not yet delivered, plus this frame, exceed what the live reservations of that request type still owe → close with `REG_CLOSE_8`. A reservation owes its remaining frames plus its ending, and its remaining bytes.

Rules when the service claims a decoded response for a specific request, in check order:

1. The row is not a response row → close with `REG_CLOSE_9`.
2. No live reservation for the response's request → close with `REG_CLOSE_6`.
3. The response answers another request type, or the service claims an ending as a non-ending response, or a non-ending response as an ending → close with `REG_CLOSE_9`.
4. The response exceeds the reservation's remaining frames or bytes → close with `REG_CLOSE_7`.

Sender rule: a responder never sends more frames or bytes than the response cap, and ends every exchange with one ending.

### 8.8 Subscriptions

A subscription has three update kinds that the subscriber sends on the subscription row: `Open`, `Grant` and `Close`.
The publisher answers with pages (the page row) and one terminal outcome (the terminal row).

The reactor spec encodes updates, pages and outcomes.
Every update encoding MUST carry these values:

| Value | Meaning |
|---|---|
| key | Names the subscription within the session. |
| kind | `Open`, `Grant` or `Close`. |
| sequence | `0` for `Open`, then one more for each later update of the same key. |
| acknowledged | A cursor: the start for `Open`; for `Grant` and `Close`, the last page the subscriber accepted, or the previous acknowledgement. |
| added credit | Objects and bytes for `Open` and `Grant`. None for `Close`. |

The credit window is the credit granted so far minus the progress acknowledged so far, in objects and in bytes.
The window MUST stay within the row's `credit` in both units.
Each page spends at least one object and its payload length in bytes.
A terminal outcome spends nothing.

Publisher rules for `Open` (in check order):

1. `sequence` is not `0` → close with `REG_CLOSE_12`.
2. The key is live or tombstoned → close with `REG_CLOSE_18`.
3. The added objects or the added bytes are `0` → close with `REG_CLOSE_14`.
4. The added credit exceeds the row's credit in either unit → close with `REG_CLOSE_15`.
5. The session holds `2 × max_live` subscription slots → close with `REG_CLOSE_19`. A subscription holds its slot from its `Open` until the write of its terminal outcome finishes.
6. The session holds `max_live` or more → admit and record it. Never act against the peer.
7. Drop the oldest tombstones until at most `max(0, max_live − 1 − live)` tombstones remain (dropping all tombstones when `live ≥ max_live`), then add the subscription.

Publisher rules for `Grant` and `Close` on a live key (in check order):

1. The key already received `Close` → close with `REG_CLOSE_17`.
2. `sequence` is not the previous sequence plus one → close with `REG_CLOSE_12`.
3. `acknowledged` names neither the current acknowledgement nor a page in the cursor history → close with `REG_CLOSE_13`.
4. (`Grant` only) The added objects and the added bytes are both `0` → close with `REG_CLOSE_14`.
5. (`Grant` only) The window after the grant exceeds the row's credit → close with `REG_CLOSE_15`.
6. `Close` stops new pages. The publisher sends the terminal outcome after the pages already queued.

Publisher rules for an update whose key is not live:

1. No tombstone has the key → close with `REG_CLOSE_10`.
2. The ended subscription had received `Close` → close with `REG_CLOSE_17`.
3. `sequence` is not the tombstone's sequence plus one → close with `REG_CLOSE_12`.
4. A crossed `Close` removes the tombstone.
5. A crossed `Grant` adds no credit in both units → close with `REG_CLOSE_14`.
6. A crossed `Grant` raises the ended subscription's granted credit above its consumed credit plus the row's credit, in either unit → close with `REG_CLOSE_16`.
7. Otherwise the publisher sends nothing for the crossed `Grant`. It sets the tombstone's last sequence to the `Grant`'s `sequence` and adds the `Grant`'s credit to the tombstone's granted credit. Rules 3 and 6 check a later crossed update of the same key against these values.

An ended subscription leaves a tombstone so that the publisher recognizes updates that crossed the terminal outcome.
A tombstone keeps the key, the last sequence, the granted and consumed credit, and whether `Close` arrived.

Subscriber rules:

1. At the header check, a page or terminal frame when no subscription is live → close with `REG_CLOSE_6`.
2. At the header check, a page whose payload no live subscription's unspent credit covers with one object → close with `REG_CLOSE_7`.
3. At the header check, queued pages whose objects or bytes exceed the live subscriptions' total unspent credit → close with `REG_CLOSE_7`.
4. After decode, a page or terminal outcome for a key that is not live → close with `REG_CLOSE_10`.
5. After decode, a page with no object, or above its subscription's unspent credit → close with `REG_CLOSE_11`.
6. The subscriber accepts pages that cross its own `Close`.

Sender rules for the subscriber:

1. A subscriber holds at most `max_live` subscriptions per session. It sends an `Open` beyond that only after it receives a terminal outcome.
2. A subscriber never reuses a key that is live or that the publisher may still hold as a tombstone.
3. A subscriber sends no update for a key after its `Close`.
4. Every grant keeps the window within the row's credit.

Sender rules for the publisher:

1. A publisher sends a page only within the subscription's unspent credit.
2. A publisher ends every subscription with one terminal outcome, which needs no credit.
3. A publisher remembers at least `credit.objects` sent pages for acknowledgements.

### 8.9 Sender obligations

A conformant sender:

1. sends only rows from the stream kind's table, with zero flags and payloads within bounds;
2. respects the frame caps and `max_message_bytes` of section 4.3;
3. paces each cadenced row at its `send_interval` and keeps one unwritten message per row;
4. pays each metered row from its own bucket and holds at most `sender_allowance` paid and unwritten;
5. keeps requests within the advertised limit, and answers each with one ending within its response cap;
6. follows the subscription sender rules of section 8.8;
7. sends at least one frame on the connection within each negotiated idle timeout, or accepts that the peer closes the connection (section 9.9). The services' cadenced announcements meet this.

## 9. Admission and resource limits

This section is local policy.
Another implementation may choose other values and still interoperate.
Zakura's resource bounds depend on these values.

### 9.1 Admission host

Every per-address limit keys on the **admission host** of the remote IP address:

1. The node folds an IPv6 address that embeds an IPv4 address to that IPv4 address. The forms are IPv4-mapped (`::ffff:a.b.c.d`), IPv4-compatible (`::a.b.c.d`, except `::` and `::1`), 6to4 (`2002:AABB:CCDD::/48`), Teredo (`2001:0::/32`, the last 32 bits inverted) and the well-known NAT64 prefix (`64:ff9b::/96`).
2. When the result is a global unicast IPv6 address (`2000::/3`), the node zeroes its last 64 bits. One /64 is one admission host.
3. Every other address stays exact.

### 9.2 Inbound admission before TLS

When the QUIC endpoint receives a new connection attempt, the node decides it in this order before any TLS work.
"Retry or refuse" means: send a QUIC Retry when the source address is not yet validated, otherwise refuse (see [01](01-quic-transport-and-identity.md)).

1. The node is shutting down → ignore the attempt.
2. Per-address check (below) fails → retry or refuse.
3. Every handshake slot is taken, or inbound connections hold the inbound share of the handshake slots → retry or refuse.
4. No inbound connection slot is free → refuse. A preferred place that no node of the Miner Mesh preferred set fills counts as free for a caller whose `NodeId` the node does not yet know ([08](08-overlay-miner-mesh.md), section "Inbound admission").
5. The node cannot reserve a handshake slot → retry or refuse.
6. The handshake cadence (section 9.3) refuses → retry or refuse.
7. Otherwise accept and start TLS.

Per-address check, with `in_flight` the number of inbound control handshakes from the admission host plus the pending handshakes in the attempt's pending group, which Zakura sets to the admission host (see [01](01-quic-transport-and-identity.md), section "QUIC-level admission"):

1. `in_flight >= 4` → fail.
2. When `registered + in_flight < 16`: a validated source passes. An unvalidated source fails when this attempt would bring the admission host to 4 handshakes in progress or to 16 connections.
3. When `registered >= 16` and `in_flight == 0`: a validated source passes, so that a restarted node can replace its own stale connection. An unvalidated source fails.
4. Otherwise fail.

Here 4 is `max(1, floor(max_pending_handshakes / 8))`, and 16 is the per-address connection limit.
A QUIC attempt that the endpoint cancels before TLS gets its cadence tokens back.
Once TLS starts, the tokens stay spent, even when a later step refuses the connection.

### 9.3 Handshake cadence

The node keeps two ledgers: one for validated sources and one for unvalidated sources.
A spoofed source can only charge the unvalidated ledger.

Each ledger has a node bucket and per-host buckets:

- The node bucket holds 24 tokens and regains one every 1/24 s.
- Each admission host has a host bucket that holds as many tokens as the per-address connection limit (16) and refills all of them in 1 s.
- Each admission host has a share bucket that holds 1 token and regains it every 1/3 s.
- A ledger holds at most as many hosts as the node has connection slots and handshake slots (102 + 32 = 134 at defaults). A host whose buckets are both full leaves the ledger when room is needed.

An attempt is decided in this order:

1. The node bucket is empty → refuse.
2. The host is new and the ledger has no room after dropping full hosts → refuse.
3. The host bucket is empty → refuse.
4. When the node bucket holds 8 tokens or fewer, take one token from the host's share bucket. The share bucket is empty → refuse.
5. Take one token from the host bucket and one from the node bucket.

A refund (section 9.2) returns one token to the node bucket, the host bucket and the share bucket, each up to its capacity.

Reason: the last 8 node tokens go only to hosts within their share, so a few busy hosts cannot use up the node's attempts.

### 9.4 Connection slots, the outbound reserve and the dial reserve

- The node admits at most `max_connections` ordinary connections (92 by default, lowered by the budget in section 9.7).
- The per-host admission limit is 16 registered connections and 4 inbound handshakes in progress for each admission host (section 9.2).
- The inbound share of a limit `L` is `L - max(1, floor(L / 4))` when `L >= 2`, and `L` otherwise. The rest of `L` is the outbound reserve: slots that inbound peers cannot take. This node's dials may use any free slot, the inbound share included.
- Inbound connections take at most the inbound share of `max_connections` (69 of 92). The outbound reserve is 23.
- The node holds at most `max_pending_handshakes` handshake slots (32), so it runs at most that many control handshakes at once. Inbound handshakes take at most the inbound share (24). The outbound reserve is 8.
- The node may hold preferred places for Miner Mesh preferred gateways (see [08](08-overlay-miner-mesh.md)). The budget funds at most 10 such places (section 9.7).

The node passes these limits to its QUIC endpoint, which enforces them as [01](01-quic-transport-and-identity.md) describes:

| Endpoint limit | Rule | Default |
|---|---|---:|
| Live QUIC connections | ordinary connection slots + funded places + handshake slots | 134 |
| Inbound QUIC connections | inbound share of `max_connections` + funded places + inbound share of handshake slots | 103 |
| **Dial reserve** | QUIC connection slots that inbound connections and discovery dials cannot take, so that bootstrap and maintained dials can always start: `min(8, max(1, live - inbound))` | 8 |
| Closing QUIC connections | 2 per live connection | 268 |

Reason: 8 is the largest number of direct addresses in one discovery record (see [03](03-reactor-discovery.md)), so the dial reserve lets one dial reach every address of a full record while inbound connections fill every other slot.

### 9.5 Registration and duplicates

After the control handshake, the node registers the connection under the peer's `NodeId`.

1. A connection with no attributable remote IP → close with close code `1`.
2. The peer's admission host already holds 16 registered connections, and none of them belongs to the same `NodeId` → close with close code `1`.
3. A registered connection to the same `NodeId` exists → the duplicate rule below decides.

Duplicate rule:

1. Each connection's tiebreak value is the 32-byte `NodeId` of that connection's initiator.
2. The node keeps the connection with the smaller tiebreak value. On a tie it keeps the existing connection.
3. When the new connection wins, the node closes the existing one.
4. When the new connection loses, the node closes it with close code `0`. When the existing connection is old enough, the node closes it too, so the peer's next dial finds a free place. "Old enough" is 5 s when both connections share an admission host and 300 s otherwise.

Both ends of a simultaneous open compute the same tiebreak, so both keep the same connection.

A node that dials an old `NodeId` and finds through TLS that the peer now answers under a new `NodeId` closes the connection with close code `0` before the control handshake when it already has a registered connection to the new `NodeId`.

### 9.6 Capability changes

The negotiated mask is fixed for a connection.
When the node starts offering the header-sync bit (see [04](04-reactor-header-sync.md) and [09](09-node-integration-and-dual-stack.md)), it closes every registered connection with close code `0`, and every handshake in progress under the old mask closes after registration with close code `0`.

### 9.7 Peer memory budget and connection count

The **peer memory budget** (default 16 GiB, 17,179,869,184 B) bounds the QUIC memory the node can hold:

```
need(C) = S × 256 MiB + H × handshake_bytes + C × admitted_bytes
```

- `S` is the number of bound UDP sockets: 1 with a configured listen address (the default), 2 without one (loopback IPv4 and IPv6). Each socket has a 256 MiB datagram queue.
- `H` is `max_pending_handshakes` (32).
- `handshake_bytes` is the QUIC connection receive window before registration plus the send window: 32 MiB + 32 MiB = 64 MiB.
- `admitted_bytes` is `handshake_bytes` plus the receive share of every native stream kind that the node registers. The transaction-relay and BPv1 shares count only when those services are registered ([09](09-node-integration-and-dual-stack.md), section "Services on the v2 stack").
- A closing connection is charged nothing, because closing releases its stream buffers.

The node admits `funded = floor((budget - S × 256 MiB - H × handshake_bytes) / admitted_bytes)` connections.
It sets:

- `max_connections = min(max(configured max_connections, 1), funded)`;
- funded places = `min(funded - max_connections, 10)`: the preferred places ([08](08-overlay-miner-mesh.md)) that the budget pays for.

The budget never lowers QUIC windows or receive shares.

Defaults:

| Value | Mainnet and Testnet | Regtest |
|---|---:|---:|
| Sum of native receive shares | 68,771,543 B | 70,865,153 B |
| `admitted_bytes` | 135,880,407 B | 137,974,017 B |
| `funded` | 108 | 107 |
| `max_connections` | 92 | 92 |
| Funded places | 10 | 10 |

The reactor specs give each receive share.
The default budget is the smallest whole number of GiB that funds 102 connections (92 plus 10 funded places) on both networks. Regtest needs 16,489,268,838 B, which rounds up to 16 GiB.

After registration, the node raises the connection's QUIC receive window once, to 32 MiB plus the receive shares of the negotiated stream kinds.
Every stream's QUIC receive window is the largest receive share of any stream kind, and at least 16 MiB (43,318,458 B at defaults).
A reactor's receive share may depend on its configuration (block sync, [05](05-reactor-block-sync.md)).
The largest share MUST NOT exceed the QUIC stream receive window ceiling of 256 MiB ([01](01-quic-transport-and-identity.md)); a node refuses a configuration that breaks this.

### 9.8 Startup checks

The node refuses to start the v2 stack when:

1. the budget funds fewer than `min(max_connections, C)` connections, where `C = max(16, 2 × max(4, B) + 1)` and `B` is the number of distinct seed `NodeId`s other than this node's own. With the 9 Mainnet seeds, `C` is 19. Configuration loading does not know the node's key, so it counts every seed `NodeId` minus one (`C` is 17 on Mainnet) and leaves out the transaction-relay shares;
2. the QUIC memory at the admitted connection count (`max_connections` plus funded places) exceeds the budget;
3. `nat_traversal` is `true`. The QUIC transport has no NAT traversal;
4. the QUIC keep-alive interval is not below the QUIC idle timeout, or the advertised `idle_timeout_millis` is not below the QUIC idle timeout;
5. the largest receive share exceeds the QUIC stream receive window ceiling (section 9.7), a QUIC setting is outside the range that [01](01-quic-transport-and-identity.md) gives, or `quic.stream_receive_window_bytes` is below block sync's largest frame (`3,145,736 B`, even though transport-level validation in [01](01-quic-transport-and-identity.md) allows down to `64 KiB`).

### 9.9 Per-connection limits

| Limit | Default | Outcome |
|---|---:|---|
| Stream opens the peer may start | bucket of 32, refilling 32 per second, full at the start | reset with code `3` (section 4.4 check 2) |
| Open streams | negotiated `max_open_streams` | reset with code `1` (section 4.4 check 1) |
| Inbound stream setups in progress | 1 | the node accepts the next stream after the current one finishes setup |
| Inbound queue per stream | `max_inbound_queue_depth / persistent streams`, at least 1 | the reader waits |
| Frame write time | 10 s per frame | the session ends |
| Connection idle time | negotiated `idle_timeout_millis` (149,999 ms) with no admitted frame on any stream | close with close code `0` (neutral, `Timeout`) |
| Teardown drain | 1 s | the node aborts the remaining session tasks |

## 10. Closes

### 10.1 Close and reset codes

| Code | Name | Meaning |
|---:|---|---|
| `0` | neutral | A duplicate, idle time, a capability change, a failed control handshake, a session member that ends without a graceful drain, and every connection close that no other row names, fault closes included. |
| `1` | resource | A local limit refused the connection or stream; session assembly refused a member; an abandoned offer's members; negotiated limits too small for the services (section 5.7). |
| `2` | bad prelude | A malformed prelude, a frame that broke a header-check rule (`REG_CLOSE_1` to `REG_CLOSE_8`), FIN inside a frame's payload, an opener that the open mode does not allow, or a local write failure. |
| `3` | rate limit | The stream-open bucket was empty, or a metered row overran its byte bucket. |
| `4` | oversize | The local sender could not encode its own frame within the cap, or a received payload exceeds `max_message_bytes` (`CONN_CLOSE_18`, `CONN_CLOSE_22`). |
| `5` | unknown stream | Unknown stream kind or version, unnegotiated capability, or superseded version. |

A node that closes a connection for a fault close row first resets the offending stream with the code that section 8.3 or section 4.4 names, then closes the connection with close code `0`.
Close and reset codes carry no blame.
A receiver MUST NOT treat any received code as evidence against itself or the peer.

What a receiver does with each signal:

- A reset or stop of a member stream → the session ends (section 7.6). The connection stays.
- A reset of a stream during setup → the opener abandons the offer and MAY retry after its reopen backoff.
- A connection close with any code → the node tears the connection down and releases its connection-scoped state. Whether and when it redials is local policy.

### 10.2 `CONN_CLOSE_*` rows

| Row | Trigger | Checked at |
|---|---|---|
| `CONN_CLOSE_14` | A persistent stream's prelude carries a request ID. | Stream setup, section 4.4 check 7. |
| `CONN_CLOSE_15` | A request/response stream's prelude carries no request ID. | Stream setup, check 8. |
| `CONN_CLOSE_16` | A prelude's `max_frame_bytes` is 8 or less. | Stream setup, check 9. |
| `CONN_CLOSE_17` | A multi-stream member has wire ID `0`, repeats a member kind of its offer, or arrives after its offer's deadline. | Session assembly, section 7.4. |
| `CONN_CLOSE_18` | A payload above `max_message_bytes`, a metered row past its byte bucket, or FIN inside a frame's payload. | Per-frame, sections 8.3 and 8.5. |
| `CONN_CLOSE_22` | A request frame above `max_message_bytes`. | Request/response streams only. |
| `CONN_CLOSE_23` | The service rejects a request as a protocol error. | Request/response streams only. |
| `CONN_CLOSE_24` | A frame delivered to a service that accepts no request frames. | Request/response streams only. |

No current service registers a request/response stream, so rows 15, 22, 23 and 24 cannot fire between current nodes.
The reactor specs use their own rows for decode and domain failures.

### 10.3 `REG_CLOSE_*` rows

| Row | Trigger | Checked at |
|---|---|---|
| `REG_CLOSE_1` | A frame longer than `min(inbound cap, row payload max + 8)`. | Header check. |
| `REG_CLOSE_2` | A message type that no row on this reader declares. | Header check. |
| `REG_CLOSE_3` | Nonzero flags. | Header check. |
| `REG_CLOSE_4` | A payload below the row's minimum. | Header check. |
| `REG_CLOSE_5` | More than twice the advertised limit of open requests. | Request admission, section 8.6. |
| `REG_CLOSE_6` | A response, page or terminal outcome with no live reservation or subscription. | Header check, or response claim. |
| `REG_CLOSE_7` | A response or page past its reservation's or subscription's remaining frames, bytes or credit. | Header check, or response claim. |
| `REG_CLOSE_8` | Queued responses past what the live reservations owe. | Header check. |
| `REG_CLOSE_9` | A claim on a row that is not a response row, a response to another request, an ending claimed as a non-ending response, or a non-ending response claimed as an ending. | Response claim. |
| `REG_CLOSE_10` | A subscription message for no live subscription, or an update for no live or tombstoned key. | Subscriber after decode, or publisher. |
| `REG_CLOSE_11` | A page with no object or above its subscription's credit. | Subscriber after decode. |
| `REG_CLOSE_12` | An update out of sequence. | Publisher. |
| `REG_CLOSE_13` | An acknowledgement of no sent page. | Publisher. |
| `REG_CLOSE_14` | An `Open` without both units of credit, or a `Grant` that adds none. | Publisher. |
| `REG_CLOSE_15` | A grant past the row's credit window. | Publisher. |
| `REG_CLOSE_16` | A crossed grant past the ended subscription's window. | Publisher. |
| `REG_CLOSE_17` | An update after `Close`. | Publisher. |
| `REG_CLOSE_18` | An `Open` that reuses a live or tombstoned key. | Publisher. |
| `REG_CLOSE_19` | An `Open` past twice `max_live`. | Publisher. |

Every `REG_CLOSE_*` row is a fault close.
The fault names the stream kind and version on which the peer broke the row.

### 10.4 Neutral causes

A neutral close records one cause:

| Cause | When |
|---|---|
| `LocalCancellation` | Shutdown, a retired session, a finished exchange, or a local bug such as a service task panic. |
| `ResourceRefusal` | A local limit refused the connection or its work. |
| `IncompatibleConfiguration` | The negotiated limits or layouts cannot carry the services (section 5.7), or the peer opened an initiator-only service as responder. |
| `IoFailure` | The transport failed: a stream accept, a stream setup, a read or a write. |
| `Timeout` | A deadline passed: the connection idle time (section 9.9) or a deadline that a reactor spec names, for example [03](03-reactor-discovery.md). |
| `StallPolicy` | A stall that closes the connection under the service's stall escalation (section 7.7). |

A connection records the first outcome that any task sets.
Later outcomes do not replace it.
The recorded outcome is local: no close code carries it to the peer.
BPv1 closes without recording an outcome at this revision (07, Appendix B).

### 10.5 Close properties

Every implementation of this spec MUST keep these five properties.

1. **Sound**: a conformant peer never causes a fault close.
2. **Complete**: every violation that the close rows name closes the connection with that row.
3. **Contained**: a fault or stall ends only the offending session or connection. Other connections and the connection's other services keep running. A park keyed by peer refuses only the peer's new sessions of the parked service (invariant 14).
4. **Local faults stay local**: a full local budget, a local storage error, a local encode error or a local task panic never becomes a fault against the peer.
5. **Neutral closes stay neutral**: shutdown, duplicates, capability changes, timeouts and stalls never record a fault.

## 11. Constants and configuration

| Name | Value | Configuration key (`[network.zakura]`) |
|---|---|---|
| Control payload ceiling | 16,384 B | fixed |
| `p2pv2up` payload ceiling | 4,096 B | fixed |
| Legacy messages read while waiting for a `p2pv2up` message | 4 | fixed |
| Local `max_control_frame_bytes` ceiling | 1,048,576 B (1 MiB) | fixed |
| Local `max_message_bytes` and `max_frame_bytes` | 4,194,304 B (4 MiB) | fixed |
| Local `max_open_streams` | 1,024 | fixed |
| Local `max_inbound_queue_depth` | 4,096 | fixed |
| Local `idle_timeout_millis` ceiling | 600,000 ms | fixed |
| Control version, `p2pv2up` `prelude_version` | 1, 1 | fixed |
| Frame header | 8 B | fixed |
| Control handshake deadline | 10 s | fixed |
| Prelude read deadline, per read | 3 s | fixed |
| Multi-stream offer deadline and service deferral | 3 s | fixed |
| Session open and prelude write deadline | 10 s each | fixed |
| Frame write deadline | 10 s | fixed |
| Reopen backoff | 250 ms doubling to 8 s | fixed |
| Teardown drain | 1 s | fixed |
| Duplicate eviction age, same admission host | 5 s | fixed |
| Duplicate eviction age, other host | 300 s | fixed |
| Cadence sizing outage | 600 s | fixed |
| Byte-rate receiver refill headroom | 1/8 | fixed |
| QUIC idle timeout | 150 s ([01](01-quic-transport-and-identity.md)) | `quic.idle_timeout_secs` |
| Negotiated idle timeout sent | QUIC idle timeout minus 1 ms (149,999 ms) | derived |
| Listen address | `0.0.0.0:8234` | `listen_addr` |
| `max_connections` | 92 | `max_connections` |
| Per-address connections | 16 | `max_connections_per_ip` (`0` means 16) |
| Handshake slots | 32 | `max_pending_handshakes` |
| Per-address handshakes | `max(1, floor(handshake slots / 8))` = 4 | derived |
| Outbound reserve | `max(1, floor(L / 4))` of each limit `L` with `L >= 2`, else 0: 23 connections, 8 handshake slots | derived |
| Dial reserve | 8 QUIC connection slots | derived |
| Stream opens per second | 32 | `stream_open_rate_per_second` |
| Messages per second on a stream without a table | 2,048 | `message_rate_per_second` |
| Node handshake bucket | 24, refilling 24 per second | fixed |
| Node handshake reserve | 8 tokens | fixed |
| Host handshake bucket | per-address connection limit (16), refilling in 1 s | derived |
| Host share bucket | 1, refilling every 1/3 s | fixed |
| Peer memory budget | 17,179,869,184 B (16 GiB) | `peer_memory_budget_bytes` |
| Socket datagram queue | 256 MiB per socket | fixed |
| QUIC connection receive window before registration | 32 MiB | `quic.receive_window_bytes` |
| QUIC send window | 32 MiB | `quic.send_window_bytes` |
| QUIC stream receive window floor | 16 MiB | `quic.stream_receive_window_bytes` |
| Funded places at most | 10 | fixed |
| Startup floor on funded connections | `max(16, 2 × max(4, B) + 1)` | derived |
| Private cohort tag | none | `dev_network` |
| NAT traversal | must be `false` | `nat_traversal` |

## 12. Invariants

1. A node allocates no payload buffer for a frame before the header check passes.
2. A conformant sender never triggers `REG_CLOSE_1` to `REG_CLOSE_19` or `CONN_CLOSE_14` to `CONN_CLOSE_18`. Appendix B note 3 records the one timing case in which the current code can break this for `CONN_CLOSE_17`.
3. An empty cadence bucket never closes a connection.
4. A metered row's receiver bucket never runs out for a sender that follows section 8.5.
5. A conformant requester never has more than its advertised limit of open requests at the responder; a responder faults only above twice that limit.
6. A reservation whose request frame has started to be written ends only by its ending or by the end of its session.
7. A subscription's credit window never exceeds the row's credit on either side.
8. A reopen never resets a connection's cadence buckets, byte buckets or reopen count. It never resets the stall count either, except in transaction relay, block sync and BPv1 (section 7.7).
9. Each service has at most one session per connection.
10. Two nodes that open connections to each other at the same time keep the same connection.
11. The QUIC memory of all admitted connections, of `max_pending_handshakes` connections that have not registered, and of the socket queues stays within the peer memory budget.
12. No admission host holds more than 16 registered connections, except for one replacement connection while a same-`NodeId` redial replaces its own stale connection.
13. The node starts no TLS handshake for an attempt that the cadence of section 9.3 refuses.
14. A stall or fault on one connection never ends a running session on another connection. A park keyed by peer ends the peer's new sessions of the parked service on every connection until the park ends ([04](04-reactor-header-sync.md), [05](05-reactor-block-sync.md), [06](06-reactor-tx-relay.md)).

## Appendix A. Source map

Paths are under `crates/zakura-network/src/` at `f4df2a7e43`.

| Section | Code |
|---|---|
| 3 Wire primitives | `zakura/wire_codec/{reader.rs,list.rs,item.rs,message.rs,error.rs}` (`BoundedReader::compact_size`, `List`, `Bool`, `HeightLe`, `BlockHash`, `encode_frame`, `decode_frame`); `zakura/handshake.rs` (`read_bounded_bytes`, `read_bounded_bytes_list`, `read_optional_bounded_bytes`) |
| 4.1 Control stream encoding | `zakura/handler.rs` (`write_control_payload`, `read_control_payload`) |
| 4.2 Prelude | `zakura/handshake.rs` (`StreamPrelude`, `STREAM_PRELUDE_MAGIC`); `zakura/handler.rs` (`read_stream_prelude`); `zakura/handler/service_session.rs` (`open_ordered_stream`) |
| 4.3 Frame | `zakura/handshake.rs` (`Frame`, `FRAME_HEADER_BYTES`, `frame_cap_carries_payload`); `zakura/handler.rs` (`inbound_frame_cap_for_stream`, `application_frame_cap`, `peer_accepted_frame_cap`, `encode_ordered_frame`) |
| 4.4 Stream setup | `zakura/handler.rs` (`begin_bi_stream_setup`, `finish_bi_stream_setup`); `zakura/handshake.rs` (`PreludeRejection::close_outcome`) |
| 5 Control handshake | `zakura/handshake.rs` (`ZakuraControlHello`, `ZakuraControlAck`, `ZakuraInitialLimits`, `validate_initial_limits`, `ZakuraHandshakeConfig::for_network_with_dev_cohort`, `derive_dev_chain_id`, `ZakuraNetworkId`); `zakura/handler.rs` (`run_native_initiator_control_steps`, `run_native_responder_handshake`, `ZakuraLocalLimits::{initial_limits, clamp, accepted_limits_for}`, `minimum_ordered_queue_capacity`) |
| 6 `p2pv2up` | `zakura/handshake.rs` (`P2pV2Upgrade`, `P2pV2UpgradeInit`, `P2pV2UpgradeAccept`, `P2pV2UpgradeReject`, `ZakuraRejectReason`, `select_zakura_protocol`, `validate_peer_hints`); `peer/handshake.rs` (`should_attempt_zakura_upgrade`, `run_initiator_upgrade`, `run_responder_upgrade`, `read_upgrade_prelude`, `send_upgrade_reject`); `zakura.rs` (`node_addr_from_hints`) |
| 7 Sessions | `zakura/transport/registry.rs` (`selected_session_streams`, `persistent_streams_for_negotiated`, `SessionLayout`); `zakura/transport/service.rs` (`SessionPolicy`, `SessionOpening`, `SessionDemand`, `Stream`); `zakura/handler/service_session/state.rs` (`PendingState`, `ServiceSessionState`, `opens_ordered_stream_locally`, `ordered_session_reopen_backoff`); `zakura/handler/service_session.rs` (`spawn_service_session`, `SetupIo`); `zakura/regulation/stall.rs` (`StallClose`) |
| 8 Regulation | `zakura/transport/message_rule.rs` (`MessageRule`, `MessageRole`, `Cadence`, `ByteRate`, `Credit`); `zakura/transport/message_rule/{frame_filter.rs,layout.rs,budget.rs}`; `zakura/regulation/{cadence.rs,serve.rs,reservations.rs,subscription.rs,subscription/*}`; `zakura/handler.rs` (`read_frame_under`, `admit_inbound_message`, `admit_tabled_message`, `persistent_stream_worker_with_policy`, `ordered_read_close`, `read_close_outcome`) |
| 9.1 to 9.3 Admission | `zakura/ip.rs` (`canonical_ip`, `admission_host`); `zakura/transport/handshake_counts.rs` (`ip_admission`, `admit_cadence`, `refund_cadence`, `inbound_share`); `zakura/handler.rs` (`Acceptor for ZakuraProtocolHandler`) |
| 9.4 to 9.6 Places, registration | `zakura/transport/handshake_counts/slots.rs`; `zakura/handler.rs` (`ZakuraSupervisorHandle::register`, `deregister`, `native_connection_transcript_hash`, `i_open_collision_winner`, `serve_reported_native_dial_connection`, `enable_header_sync_and_renegotiate`); `zakura/handshake.rs` (`ZakuraPeerSupervisor::register_authenticated`) |
| 9.7 to 9.8 Memory | `zakura/peer_memory.rs` (`budget_admitted_connections`, `budgeted_max_connections`, `min_budgeted_connections`, `DEFAULT_ZAKURA_PEER_MEMORY_BUDGET_BYTES`); `zakura/transport/lifetime.rs` (`ReactorShares`); `zakura/node_envelope.rs`; `config.rs` (startup validation) |
| 9.9 Per-connection limits | `zakura/handler.rs` (`serve_connection`, `TokenBucket`, `per_stream_inbound_queue_depth`, `freshness_reaper`, `drain_stream_workers`) |
| 10 Closes | `zakura/transport/close.rs` (`CloseRow`, `CloseOutcome`, `NeutralCause`); `zakura/handler.rs` (`ZAKURA_CLOSE_*`); `zakura/transport/pipe.rs` (`handle_pipe_exit`) |

## Appendix B. Implementation notes

1. **Upgraded handshake path.** The code defines `handshake_path = 0` (upgraded), the two upgrade nonces and an upgrade transcript, `BLAKE2b-256(personalization "zakura-upgrade1", initiator version message || responder version message || Init with discriminator || Accept with discriminator)`. Each serialized legacy `version` message concatenates `u32le` version, `u64le` services, `i64le` Unix seconds, receiving address, sending address, `u64le` nonce, `CompactSize` length plus user-agent bytes, `u32le` starting height, and a `bool` relay byte (`0` or `1`); each address holds `u64le` services, 16 network-order IP bytes (IPv4 mapped to IPv6), and a big-endian `u16` port. No node sends this path: after `p2pv2up`, the TCP initiator makes an ordinary native dial. A responder rejects path `0`. This spec requires path `1` and all-zero upgrade fields.
2. **Reject reasons.** `p2pv2up` validation computes a specific reject reason, but the responder always sends `8`. This spec requires receivers to treat all reasons alike, so either behavior interoperates.
3. **Late multi-stream members.** A member that arrives at or after its offer's deadline is a `CONN_CLOSE_17` fault. The connection loop expires offers before it handles a new member, so a late member is normally deferred with reset code `1` instead. A member can still meet the fault in the short window between the loop's choice and its clock read. A conformant opener cannot control arrival time, so the fault conflicts with the Sound property.
4. **Message-cap check.** The inbound cap already limits a payload to `max_message_bytes`, so the separate `max_message_bytes` check that leads to `CONN_CLOSE_18` cannot fire on a persistent stream. An oversized frame closes with `REG_CLOSE_1` first.
5. **Streams without a table.** The code lets a stream kind declare no message table. Such a stream skips steps 3 to 5 of the header check and keeps the frame cap of step 7. It charges one bucket of 2,048 messages per second per connection and stream kind; an empty bucket closes the connection as a neutral `ResourceRefusal` and resets the stream with code `3`. Every production stream kind declares a table, so this path serves only test and recorder services.
6. **Request/response streams.** The prelude's request ID, `CONN_CLOSE_15`, `CONN_CLOSE_22`, `CONN_CLOSE_23` and `CONN_CLOSE_24` serve request/response streams, which no production service registers.
7. **Ack nonce check.** The initiator checks the `Ack`'s `peer_nonce` against itself, so only `remote_peer_nonce` constrains the `Ack`. This spec states only the effective rule.
8. **Empty `node_id`.** `Bytes16` decoding accepts an empty `node_id`. A `Hello` with an empty `node_id` fails rule 8 of section 5.3, and an `Init` or `Accept` with one fails static check 5 of section 6.6.
9. **Registration over-count.** When a same-host redial replaces its own stale connection at the per-host admission limit, the host briefly counts one connection above 16, until the old connection's teardown releases its charge. Each registration's charge is keyed by its connection, so a replacement never undercounts.
10. **Configuration-time budget check.** Configuration loading checks the budget without the transaction-relay shares, because the node decides at startup whether transaction relay runs. The endpoint repeats the check with every share at startup.

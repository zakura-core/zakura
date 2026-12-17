# 07 — BPv1 block propagation specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/07](../../design/p2p/07-reactor-bpv1.md).

## 1. Scope

BPv1 delivers newly mined blocks near the chain tip.
The proposer splits the block's transactions after the coinbase into erasure-coded parts and commits to them in the coinbase before it mines.
Other nodes forward the block's metadata, push and pull parts, check every part against the BPv1 commitment on arrival, rebuild the body from any `k` parts of each stripe, and hand the block to the verifier.
A block that BPv1 does not deliver in time falls back to block sync.

This document relies on:

- [00](00-architecture-and-registry.md) for the stack-wide terms and the registry: capability bit `1 << 13`, stream kinds `11` and `12`, their local send priorities, and the discovery service ID `bpv1`.
- [01](01-quic-transport-and-identity.md) for QUIC, TLS and `NodeId`.
- [02](02-handshake-sessions-and-regulation.md) for the wire primitives, frames and stream preludes, sessions (open modes, collisions, session end and reopen, stalls, state that survives a reopen), message regulation (roles, header check, cadence, requests and commitments, responses and reservations), the peer memory budget and the closes.
- [04](04-reactor-header-sync.md) for the header chain, which admits each block header before BPv1 accepts the block's parts.
- [05](05-reactor-block-sync.md) for block sync, which downloads every block that BPv1 does not deliver.
- [08](08-overlay-miner-mesh.md) for Miner Mesh. Miner Mesh grants no BPv1 privilege.
- [09](09-node-integration-and-dual-stack.md) for the shared body claims, block-apply ownership and the verifier. Section 6.8 states only BPv1's side of the body claims.
- The Zcash protocol specification for the block header, the block hash, transaction encoding, the txid Merkle tree and the coinbase height (BIP 34).
- ZIP 244 for the authorizing data digest, the authorizing data root and `hashBlockCommitments`.
- BLAKE3 for the hash function `T` (section 4.1.4).

This document does not cover header validation, block verification or legacy block gossip.
Unmerged BPv1 changes are listed in [10](10-appendix-reserved-and-unmerged.md), section 2.7.

A node runs BPv1 when `[network.zakura.bpv1] enabled` is true (the default) and the node runs the v2 stack (`network.p2p_stack` resolves to `zakura` or `dual`; see "Operating modes" in [00](00-architecture-and-registry.md)). BPv1 starts with the stack; it does not wait for the header chain to become ready.
A node that does not run BPv1 does not offer capability bit `1 << 13`.

## 2. Terms

Stack-wide terms are in [00](00-architecture-and-registry.md), among them body claim, grace hold, BPv1 window, metadata grace, BPv1 commitment, block-sync fallback, pending metadata and txid. This document writes the BPv1 window as the window.

| Term | Definition |
|---|---|
| **body** | The serialized transactions of a block after the coinbase, concatenated, with no count prefix. `body_bytes` is its length. |
| **profile** | The parameter set that fixes part sizes and stripe geometry. The only profile is W2, profile ID `2` (section 4.1.1). |
| **coding** | The 30-byte record of one block's BPv1 encoding parameters: codec, body size, transaction count, part size and stripe geometry (section 4.1.1). |
| **part** | One `S`-byte shard of a stripe. A **source part** holds body bytes. A **parity part** holds erasure-code output. |
| **stripe** | A group of `k` source parts and `n − k` parity parts. Any `k` distinct parts of a stripe rebuild its source parts. |
| **slot** | The position of a part in its stripe, `0..n`. Slots below `k` are source parts. |
| **block place** | Room for one block that is admitted and not retired. A node has `max_concurrent_blocks` block places (section 6.2). |
| **wire index** | The number that names a part on the wire: `stripe × n + slot`. |
| **padding part** | A source part that holds no body byte (`wire_len = 0`). Every node holds it as `S` zero bytes. It never crosses the wire. |
| **part root** | The Merkle root over all parts of a block (section 4.1.5). |
| **metadata** | The content of one `HeaderMeta`: header, coinbase binding, coding, part root and proposer. |
| **proposer** | The node that mined the block and first published its metadata. `proposer_node` names it. |
| **admitting** | The state of metadata that the header chain or the BPv1 commitment check has not yet accepted. |
| **admitted block** | A block whose metadata passed admission (section 5.2). A session treats a block as admitted from the moment the node publishes the admission to it. |
| **retired block** | A block whose parts and per-peer state the node dropped. The node keeps a record of it while `top ≤ height + 32`. |
| **top** | The highest block height that BPv1 has seen: the verified tip, the best header, or a block this node mined. It never decreases (section 6.1). |
| **push** | A part sent without a request, behind a `Have` that flags it. |
| **seed part** | A part that the proposer pushes to a peer under its seed plan (section 6.4). |
| **relay flag**, **holder** | The proposer sets the relay flag on some seed parts. The peer that receives them is a **holder**: it pushes each of those parts one hop further. |
| **pull** | One `Want`, the `Part`s that answer it and its `WantEnd`. |
| **early record** | A session's hold for messages that name a block the session has not yet admitted (section 5.6). |
| **repair** | Recovery rounds that a collecting block starts when parts stop arriving (section 6.6). |
| **pull claim** | The planner's grant of one stripe slot to one peer. It lasts until the part arrives or the node releases the slot (sections 5.9 and 6.5). |
| **expected push** | A slot that a peer flagged for push and that has not yet arrived or turned late (section 6.5). |

## 3. Streams

| Property | Control stream | Data stream |
|---|---|---|
| Stream kind, version | `11`, version `2` | `12`, version `2` |
| Capability bit | `1 << 13` | `1 << 13` |
| Stream mode | Persistent. The session layout has both streams. A session starts when both are open and ends when either ends. | Same |
| Open mode | Either side | Same |
| Reopen | Yes, with the backoff in "Session end and reopen" in [02](02-handshake-sessions-and-regulation.md) | Same |
| Frame cap | 59 B: a 51 B payload plus the 8-byte frame header | 2,006,286 B: a 2,006,278 B payload plus the header |
| Inbound queue depth | 128 frames | 128 frames |
| Outbound queue depth | 128 frames | 2 frames. The session keeps the rest of its data backlog unencoded in its own queue, so it can cancel queued parts (sections 4.4, 4.5, 4.7 and 5.7). |
| Frame write timeout | 10 s per frame (per-connection limits in [02](02-handshake-sessions-and-regulation.md)) | Same |
| Receive share | 512 KiB (524,288 B) | 8 MiB (8,388,608 B) |
| Output share | 512 KiB | 8 MiB |
| Request limit advertisement | None. The limit is the fixed `max_in_flight` of 64 live `Want`s. | — |
| Stall | Section 5.10 | Section 5.10 |
| After a stall | Section 5.10 | Section 5.10 |

Capability bit `1 << 12` named BPv1 stream version 1 and is retired.
A node that offers only bit `1 << 12` runs no BPv1 session with this node and keeps the connection.

The data receive share holds one largest `HeaderMeta` frame with its 8-byte header plus 64 largest `Part` frames with headers: `(2,006,278 + 8) + 64 × (66,085 + 8) = 6,236,238` B, within 8 MiB.

Message table:

| Type | Name | Stream | Payload bytes | Role |
|---:|---|---|---|---|
| 1 | `HeaderMeta` | data | 136 to 2,006,278 | announcement; cadence: capacity 4,802, refill interval 62.5 ms, send interval 125 ms |
| 4 | `Want` | control | 51 | request; `max_in_flight` 64; no cadence |
| 5 | `StripeDone` | control | 36 | announcement; cadence: capacity 60,002, refill interval 5 ms, send interval 10 ms |
| 6 | `BlockDone` | control | 32 | announcement; cadence: capacity 60,002, refill interval 5 ms, send interval 10 ms |
| 8 | `Part` | data | 37 to 66,085 | response to type 4; does not end the exchange. A `Part` also carries pushes. |
| 9 | `Have` | data | 34 to 8,227 | announcement; cadence: capacity 300,002, refill interval 1 ms, send interval 2 ms |
| 11 | `WantEnd` | data | 7 | response to type 4; ends the exchange |

Types 2, 3, 7, 10 and 12 are unassigned on both streams.

Regulation rules that differ from the defaults of [02](02-handshake-sessions-and-regulation.md):

1. Each stream has an unpaced row: `Want` has no cadence, and `Part` and `WantEnd` answer a request that travels on the other stream. A reader therefore records an empty cadence bucket and delivers the frame (rule 5 of "Cadence" in 02). A BPv1 reader never waits on, and never closes for, a cadence.
2. BPv1 checks its own requests and responses (02, "Requests and commitments"). The transport attaches no response check to `Part` or `WantEnd` and counts no live `Want`s. `REG_CLOSE_5` to `REG_CLOSE_9` never fire on BPv1 streams. Rows `Row9WantReservationViolation`, `Row14UnwantedOrDuplicatePart` and `Row18BadWantEnd` take their place.
   Reason: a pushed `Part` arrives with no request, so the transport's reservation check would close conformant peers.

## 4. Messages

The header check of [02](02-handshake-sessions-and-regulation.md) runs before every receiver rule below.
It closes with `REG_CLOSE_2`, `REG_CLOSE_3`, `REG_CLOSE_4` or `REG_CLOSE_1` for an unknown type, nonzero flags, a short payload or an oversize frame.
A message carries no tag byte: the frame's `message_type` names it.
Each payload must be consumed to its last byte.
A payload that fails its layout, has a field out of range, or has trailing bytes closes with `Row2Decode` unless a subsection names another row.

### 4.1 Shared encodings

#### 4.1.1 Profile W2 and the coding

W2 fixes these values: `S_MIN` 4,096 B, `S_MAX` 65,536 B, `PART_ALIGN` 64 B, `STRIPE_K` 64, `MAX_STRIPES` 512, `MAX_N` 86, `MAX_PROOF_DEPTH` 16, codec ID `2`, and a largest block of 2,000,000 B.

A proposer derives the coding from `body_bytes` and `tx_count`, the transaction count including the coinbase (`tx_count ≥ 1`):

1. `S = clamp(ceil(ceil(body_bytes / 64) / 64) × 64, 4,096, 65,536)`. `S` is a multiple of 64. An empty body gives `S = 4,096`.
2. `K = ceil(body_bytes / S)`, the number of source parts.
3. `stripes = ceil(K / 64)`. It is at most 512.
4. `k = 0` when `stripes = 0`, otherwise `k = ceil(K / stripes)`.
5. `n = k + ceil(k / 3)`.

Coding layout (30 B):

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 2 | `codec_id` | `u16le` | `2` |
| 2 | 8 | `body_bytes` | `u64le` | |
| 10 | 4 | `tx_count` | `u32le` | |
| 14 | 4 | `part_bytes` | `u32le` | `S` |
| 18 | 4 | `stripes` | `u32le` | |
| 22 | 4 | `k` | `u32le` | |
| 26 | 4 | `n` | `u32le` | |

A coding is valid for a `HeaderMeta` when every rule holds, checked in this order:

1. `codec_id = 2`.
2. The header length is 1 to 4,096 B.
3. The coinbase length is 1 to 2,000,000 B.
4. `tx_count ≥ 1`, and `(part_bytes, stripes, k, n)` equal the values that steps 1 to 5 above give for `body_bytes`. `stripes ≤ 512`.
5. `tx_count = 1` if and only if `body_bytes = 0`.
6. `header length + CompactSize length of tx_count + coinbase length + body_bytes ≤ 2,000,000`, without overflow.

One stripe holds up to `64 × 65,536 = 4,194,304` B, so a W2 block of at most 2,000,000 B has zero stripes or one stripe.
Its `n` is at most 86 and its proof depth at most 7.
The wire bounds of this section (512 stripes, 16 siblings, 5,504-byte bitmaps) are wider than the geometry a valid W2 coding can reach.

#### 4.1.2 Parts

- The wire index of slot `slot` of stripe `s` is `i = s × n + slot`, for `0 ≤ i < stripes × n`.
- `wire_len(i)` is the number of payload bytes part `i` carries on the wire:
  - a parity part (`slot ≥ k`): `S`;
  - a source part: `min(S, max(0, body_bytes − (s × k + slot) × S))`.
- A source part with `wire_len(i) = 0` is a padding part.
- The payload of source part `i` is the `wire_len(i)` body bytes that start at offset `(s × k + slot) × S`.
- The **padded payload** of a part is its payload followed by zero bytes up to `S` bytes.
- An empty body (`stripes = k = n = 0`) has no parts.

#### 4.1.3 Erasure code

Each stripe consists of `k` padded source payloads of `S` bytes each, followed by `r = n − k = ceil(k / 3)` parity payloads of `S` bytes each (`S` is a multiple of 64 B in W2). A padding part enters the encoder as `S` zero bytes.

A sender MUST produce parity payloads matching the following self-contained algebraic definition over GF(2^16):

1. Skip coding for an empty body (`k = 0`). Otherwise let `m` be the smallest power of two at least `r`. Split each padded part into 64-byte chunks. For each chunk and each `j` from `0` through `31`, form one 16-bit symbol with low byte at offset `j` and high byte at offset `j + 32`. Apply steps 2 to 4 independently at each symbol position across the stripe's parts.
2. Map a 16-bit integer `x` to field element `B(x)` by taking the exclusive OR of the following hexadecimal Cantor basis values at the set bit positions of `x`, starting at bit 0:

   ```text
   0001 ACCA 3C0E 163E C582 ED2E 914C 4012
   6C98 10D8 6A72 B900 FDB8 FB34 FF38 991E
   ```

   Field addition is bitwise exclusive OR. Multiply binary polynomials modulo `x^16 + x^5 + x^3 + x^2 + 1` (`0x1002D`), where bit `i` is the coefficient of degree `i`.
3. Partition the `k` source slots into consecutive groups of `m` slots, completing the last group with zero symbols for this computation only. For each group `g` starting at `0`, interpolate the unique polynomial `P_g` over GF(2^16) of degree less than `m` whose value at `B((g + 1) × m + t)` equals `B(source[g × m + t])` for every `t` from `0` through `m − 1`.
4. For each parity index `p` from `0` through `r − 1`, evaluate every group polynomial `P_g` at `B(p)`, sum the results in GF(2^16), apply `B^{-1}` to the sum, and write the resulting low and high bytes to offsets `j` and `j + 32` of parity slot `k + p`.
5. To recover missing source symbols from any `k` received slots, form the `k × k` linear system over GF(2^16) whose source rows are identity rows and whose parity rows are the field-element coefficients obtained by applying steps 3 and 4 to unit input vectors, then solve for the `k` source symbols and run the re-encode check of section 5.8.

For `k` in `1..=3`, `r = 1` and `m = 1`, so each group holds one symbol and the sole parity part is the bytewise exclusive OR of all `k` source parts.

Informative implementation note: this code is equivalent to the high-rate Leopard additive-FFT Reed–Solomon code (`FFT_0(IFFT_m(chunk_0) xor IFFT_2m(chunk_1) xor …)` of Lin, Han and Chung, 2014) implemented by `reed-solomon-simd` 3.1.0 (`encode(k, n − k, sources)`). That crate selects its high-rate encoder whenever `next_pow2(k) > next_pow2(n − k)` or (`next_pow2(k) == next_pow2(n − k)` and `k ≤ n − k`), which holds for every BPv1 stripe (`k = 1` gives `r = 1`; every `k ≥ 2` gives `next_pow2(r) < next_pow2(k)`).
Parity is wire-visible: the part root covers it, and a receiver that decodes a stripe re-encodes its parity and compares the stripe root (section 5.8).

#### 4.1.4 Hash function `T`

`T(name, data)` is BLAKE3 in key-derivation mode with the context string `"Zakura BPv1 " ‖ name`, producing 32 bytes.

| Value | Definition |
|---|---|
| `encoding_id` | `T("encoding", coding)`, over the 30-byte coding |
| `leaf(i)` | `T("leaf", encoding_id ‖ u32le(i) ‖ padded payload of part i)` |
| `pad(p)` | `T("pad", encoding_id ‖ u32le(p))` |
| `node(l, r)` | `T("node", l ‖ r)` |

#### 4.1.5 Part tree

- `W = next_pow2(n)`, or 1 when `n = 0`. `P = next_pow2(stripes)`, or 1 when `stripes = 0`.
- The tree position of wire index `i` (stripe `s`, slot `slot`) is `s × W + slot`.
- The tree has `P × W` leaf positions. Position `p` with `p / W < stripes` and `p mod W < n` holds `leaf(i)` for the part at that position. A padding part has an ordinary leaf over `S` zero bytes. Every other position holds `pad(p)`.
- Each inner node is `node(left, right)`. The part root is the root. The **stripe root** of stripe `s` is the root of the subtree over positions `s × W` to `s × W + W − 1`.
- `tree_depth = log2(P) + log2(W)`.
- An empty body has one position, so its part root is `pad(0)`.

#### 4.1.6 Part proof

A part's proof lists `tree_depth` sibling hashes, leaf first.
A receiver verifies part `i` against the admitted coding and part root in this order:

1. `i < stripes × n`.
2. The payload length equals `wire_len(i)`.
3. The sibling count equals `tree_depth`.
4. Set `h = leaf(i)` over the padded payload, and `pos` = the tree position of `i`.
5. For each level `l` from 0: when bit `l` of `pos` is 0, set `h = node(h, sibling_l)`; otherwise set `h = node(sibling_l, h)`.
6. `h` equals the part root.

#### 4.1.7 BPv1 commitment

`C = T("commit", genesis_hash ‖ u16le(2) ‖ coding ‖ part_root ‖ proposer_node)`, where `genesis_hash` is the 32-byte hash of the network's genesis block in internal byte order and `proposer_node` is a `NodeId`. A node in a private cohort ([02](02-handshake-sessions-and-regulation.md), section "Network codes, chain ID and private cohorts") also uses `genesis_hash`, not its chain ID.

The coinbase carries `C` in a **BPv1 commitment output**: a transparent output of value 0 whose script is the 37 bytes `0x6A 0x23 0x42 0x50 0x01 ‖ C` (`OP_RETURN`, a 35-byte push, the tag `"BP"`, version `1`, then `C`).
An output that differs in value, length or prefix is not a BPv1 commitment output.

#### 4.1.8 Coinbase binding

The binding lets a node check the coinbase against the header without the body.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `coinbase_len` | `u32le` | 1 to 2,000,000 |
| 4 | var | `coinbase` | `[u8; coinbase_len]` | One Zcash transaction |
| — | var | `txid_siblings` | `List<[u8; 32], 0, 32>` | Merkle path of the coinbase txid |
| — | var | `auth_siblings` | `List<[u8; 32], 0, 32>` | ZIP 244 authorizing data path of the coinbase |
| — | 32 | `light_client_root` | `[u8; 32]` | `hashLightClientRoot` of the block |

The **binding check** of a binding against a header and a coding runs these steps in order:

1. Both sibling lists hold `d` entries, where `d = 0` when `tx_count ≤ 1` and `d = ceil(log2(tx_count))` otherwise.
2. `coinbase` decodes as one version 6 or version 7 transaction with no trailing bytes, and the transaction is a coinbase.
3. Starting from the coinbase txid, fold each `txid_siblings` entry as the right input of the txid Merkle tree's parent hash (`SHA-256(SHA-256(left || right))`, Zcash protocol specification). The result equals the header's `hashMerkleRoot`.
4. Starting from the coinbase's authorizing data digest, fold each `auth_siblings` entry as the right input of the authorizing data tree's parent hash (`BLAKE2b-256(personalization = "ZcashAuthDatHash", left || right)`, ZIP 244) to yield `auth_data_root`. Compute `hashBlockCommitments = BLAKE2b-256(personalization = "ZcashBlockCommit", light_client_root || auth_data_root || [0u8; 32])` (ZIP 244). The result equals the header's block commitments field.

The **BPv1 commitment check** of metadata admitted at height `h` runs these steps in order:

1. The NU7 network upgrade is active at `h`.
2. The binding check passes.
3. The coinbase holds one BPv1 commitment output. Zero or two or more fail.
4. Its `C` equals `C` recomputed from the metadata's coding, part root and `proposer_node`.

A sender builds the sibling lists as index-0 paths: the txid tree pairs an odd last node with itself, and the authorizing data tree pads its leaves with zero hashes to a power of two (ZIP 244).

### 4.2 `HeaderMeta` (type 1, stream 12)

Purpose: announce a block and carry everything a node needs to check its parts.
Role: announcement; cadence capacity 4,802, refill interval 62.5 ms, send interval 125 ms.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 2 | `header_len` | `u16le` | 1 to 4,096 |
| 2 | var | `header` | `[u8; header_len]` | A Zcash block header with its Equihash solution, parsed to its last byte |
| — | var | `binding` | Coinbase binding | Section 4.1.8 |
| — | 30 | `coding` | Coding | Section 4.1.1 |
| — | 32 | `part_root` | `[u8; 32]` | Section 4.1.5 |
| — | 32 | `proposer_node` | `[u8; 32]` | `NodeId` of the proposer |

The block ID is the Zcash block hash of `header`.

Sender rules:

1. A node sends the metadata of a block only after it admitted the block (section 5.2) or mined it (section 5.4).
2. A node sends a block's metadata at most once per session. It does not send it on a session on which the peer sent it, unless the node rejected the peer's copy (section 5.2). After a rejection, the node sends its own copy when it admits the block.
3. A node sends the copy it admitted, unchanged.
4. A node queues `HeaderMeta` on the data stream ahead of every queued item except earlier `HeaderMeta`s. It queues no `Part` or `Have` of the block to a peer before the block's `HeaderMeta` crossed that session in either direction.

Receiver rules (in check order):

1. The payload fails its layout, or `header` does not parse to its last byte → close with `Row2Decode`.
2. The peer already sent metadata for this block on this session, and the session holds the block as admitting, admitted or retired → close with `Row5DuplicateHeaderMeta`.
3. The session holds the block as retired → record the receipt. Nothing else happens.
4. The session holds the block as admitted → record the receipt and replay the early record for the block (section 5.6). The node still checks the received copy's coding (section 4.1.1) before ignoring it: an invalid coding closes the connection with `Row4BadMetaOrCommitment`; a valid coding is ignored.
5. Otherwise the session marks the block as admitting from this peer and hands the copy to node-wide admission (section 5.2), which decides any close.

### 4.3 `Want` (type 4, stream 11)

Purpose: request parts of one stripe.
Role: request; `max_in_flight` 64; no cadence.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `want_id` | `u32le` | Nonzero |
| 4 | 32 | `block_id` | `BlockHash` | |
| 36 | 4 | `stripe` | `u32le` | |
| 40 | 11 | `requested` | `[u8; 11]` | Bit `j mod 8` of byte `j / 8` requests slot `j`. Bits 86 and 87 are zero. At least one bit is set. |

Sender rules:

1. The requester creates the reservation before it sends the `Want`.
2. The requester keeps at most 64 live `Want`s per session, and at most 64 requested parts outstanding over all of them.
3. A `want_id` differs from the IDs of the requester's other live `Want`s on the session.
4. Live `Want`s for the same block and stripe have disjoint `requested` sets.
5. The requester asks only for slots below `n` of a stripe below `stripes` of a block it admitted.
6. The requester does not ask a peer for a part that the peer flagged for push and has not delivered.
7. A `Want` stays live until its `WantEnd` arrives or the session ends. A local timeout never ends it.

Receiver rules (in check order). A `Want` is **live** at the responder from its arrival until the responder writes its `WantEnd` to the transport.

1. `want_id` is zero, `requested` is empty, or bit 86 or 87 is set → close with `Row2Decode`.
2. `want_id` equals the ID of a live `Want` from the peer → close with `Row9WantReservationViolation`.
3. The peer already has 128 live `Want`s → close with `Row9WantReservationViolation`.
4. `requested` overlaps the set of a live `Want` for the same block and stripe → close with `Row9WantReservationViolation`.
5. The block is retired here → send `WantEnd` with `sent = 0` and reason `Retired`.
6. The block is neither admitted nor retired here → send `WantEnd` with `sent = 0` and reason `UnknownBlock`.
7. `stripe ≥ stripes`, or a set bit names a slot `≥ n` → close with `Row8BadWantRange`.
8. The peer sent `BlockDone` for the block, or `StripeDone` for the stripe → send `WantEnd` with `sent = 0` and reason `Served`.
9. Otherwise serve: queue, in ascending slot order, each requested part that the node holds, except a part already sent to the peer on this session, received from the peer, or announced by the peer. Then queue `WantEnd` with `sent` = the number of parts queued and reason `Served`.

Reason for rule 3: a conformant requester has at most 64 live `Want`s, and the responder's count also holds `Want`s whose `WantEnd` the requester has not yet read. Twice the limit covers them.

### 4.4 `StripeDone` (type 5, stream 11)

Purpose: tell a peer to stop sending parts of one stripe.
Role: announcement; cadence capacity 60,002, refill interval 5 ms, send interval 10 ms.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 32 | `block_id` | `BlockHash` | |
| 32 | 4 | `stripe` | `u32le` | |

Sender rules:

1. A node sends `StripeDone` when it holds `k` distinct verified parts of the stripe, padding parts counted.
2. A node sends it at most once per block and stripe per session, to every session that has the block admitted.

Receiver rules (in check order):

1. The block is retired here → ignore the message.
2. The block is not admitted here → hold the message in the control early record (section 5.6).
3. `stripe ≥ stripes`, or the peer already sent `StripeDone` for this stripe on this session → close with `Row10BadStripeDone`.
4. Otherwise cancel every queued unsent `Part` of the stripe to the peer. Later `Want`s for the stripe end with `sent = 0` (section 4.3).

### 4.5 `BlockDone` (type 6, stream 11)

Purpose: tell a peer that the sender holds every part of a block.
Role: announcement; cadence capacity 60,002, refill interval 5 ms, send interval 10 ms.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 32 | `block_id` | `BlockHash` | |

Sender rules:

1. A node sends `BlockDone` once it has assembled the block (section 5.8), or once the verifier accepted the block. The proposer sends it right after `HeaderMeta`.
2. A node sends it at most once per block per session, to every session that has the block admitted.

Receiver rules (in check order):

1. The block is retired here → ignore the message.
2. The block is not admitted here → hold the message in the control early record (section 5.6).
3. The peer already sent `BlockDone` for this block on this session → close with `Row11DuplicateBlockDone`.
4. Otherwise cancel every queued unsent `Part` of the block to the peer, stop pushing and announcing the block's parts to the peer, and record that the peer holds every part of the block (section 6.5 uses the record in repair rounds). A peer that is the block's proposer still receives `Have`s (section 5.5).

### 4.6 `Part` (type 8, stream 12)

Purpose: carry one part with its proof.
Role: response to `Want`, which does not end the exchange. A `Part` also carries a push.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 32 | `block_id` | `BlockHash` | |
| 32 | 4 | `index` | `u32le` | Wire index |
| 36 | 1 | `depth` | `CompactSize` | 0 to 16 (1 byte on wire); equals `tree_depth` |
| 37 | `32 × depth` | `siblings` | `[[u8; 32]; depth]` | Proof, leaf first (section 4.1.6) |
| — | var | `payload` | `[u8]` | The rest of the frame; `wire_len(index)` bytes, at most 65,536 |

The payload length of a valid `Part` frame is `37 + 32 × tree_depth + wire_len(index)`.

Sender rules:

1. A node sends a part to a peer only under one of two authorizations: a live `Want` from the peer that requests the part's slot, or a push flag for the part that the node sent earlier on this session (section 4.7).
2. A node sends each part at most once per session. It marks a part as sent when it queues it, and cancelling the queued part does not clear the mark.
3. A node never sends a part to the peer it received that part from, and never sends a padding part.
4. A node sends only parts whose proof verified, or parts it regenerated from a stripe that passed its re-encode check (section 5.8).

Receiver rules (in check order). The receiver reads the first 36 bytes and the frame length before it reads the rest.

1. The block is retired here → take one part from the block's retired part counter (section 5.7). An empty counter → close with `Row15RetiredCounterExhausted`. Otherwise drop the part.
2. The block is not admitted here:
   - The peer's metadata for the block is admitting → hold the part in the data early record (section 5.6).
   - This session dropped the peer's metadata for the block → take one part from the dropped-metadata allowance (section 5.7). An empty allowance → close with `Row15RetiredCounterExhausted`. Otherwise drop the part.
   - Otherwise → close with `Row21DataBeforeHeaderMeta`.
3. `index ≥ stripes × n`, or the payload length differs from `37 + 32 × tree_depth + wire_len(index)` → close with `Row13BadPartIndexOrProof`.
4. The peer already sent this part on this session → close with `Row14UnwantedOrDuplicatePart`.
5. Find the authorization, push first:
   - the peer flagged the part for push and has not delivered it; or
   - this session dropped a push-flagged `Have` from this peer for this block before the block was admitted here (sections 5.6 and 5.7), and the peer's flagged count for the stripe is below its push bound (section 4.7); or
   - a live outgoing `Want` to this peer requests the slot and has not received it.
   No authorization → close with `Row14UnwantedOrDuplicatePart`. A part replayed from the early record drops instead.
6. Record the part as received from the peer. Attribute it to the push or to the `Want` that authorized it.
7. This node already sent `StripeDone` for the stripe or `BlockDone` for the block → drop the part.
8. Verify the proof (section 4.1.6) against the admitted coding and part root. `depth` differs from `tree_depth`, or the proof fails → close with `Row13BadPartIndexOrProof`. A local capacity refusal (section 6.7) → drop the part.
9. Store the first valid copy of each part. A valid copy from another peer after that → drop it.

### 4.7 `Have` (type 9, stream 12)

Purpose: announce verified parts the sender holds, or authorize pushed parts.
Role: announcement; cadence capacity 300,002, refill interval 1 ms, send interval 2 ms.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 32 | `block_id` | `BlockHash` | |
| 32 | 1 | `flags` | `u8` | `0x01` push, `0x02` relay, `0x04` bitmap. After clearing `0x04`, the value is `0x00`, `0x01` or `0x03`. |
| 33 | var | `indices` | List or bitmap | See below |

Index forms:

- **List** (`0x04` clear): a `u16le` count of 1 to 4,096, then that many `u16le` wire indices in ascending order, each greater than the one before.
- **Bitmap** (`0x04` set): the rest of the payload, 1 to 5,504 bytes, with 1 to 4,096 bits set. Bit `i mod 8` of byte `i / 8` announces wire index `i`.

The **push bound** of a session for a block is `n` per stripe when the peer is the block's proposer and `n − k` per stripe otherwise.

Sender rules:

1. A node announces only verified parts it holds: received parts, or parts regenerated after a passed re-encode check.
2. A node announces each index at most once per session, in a plain or a flagged `Have`.
3. The push flag states that the sender pushes the listed parts behind this `Have` on this stream. The flagged `Have` precedes each part it flags.
4. Per stripe and session, the proposer flags at most `n` indices for push, and sets the relay flag on at most `n − k` of them. Another node flags at most `n − k` indices for push and never sets the relay flag.
5. The proposer never sends an unflagged `Have` for its own block.
6. A node SHOULD encode the smaller form: the bitmap, `ceil(stripes × n / 8)` bytes, when that length is 1 to 5,504 and less than `2 + 2 × count`; otherwise the list. A tie keeps the list. A bitmap MUST be `ceil(stripes × n / 8)` bytes long.

Receiver rules (in check order):

1. `flags` holds another value → close with `Row1FrameHeader`. Any other layout failure → close with `Row2Decode`.
2. The block is retired here → when the block's retired index counter (section 5.7) holds fewer indices than the message carries, close with `Row15RetiredCounterExhausted`. Otherwise subtract the index count from the counter and drop the message.
3. The block is not admitted here → the three cases of `Part` rule 2. A `Have` takes its index count from the dropped-metadata allowance for indices. When that allowance holds fewer, the node closes with `Row15RetiredCounterExhausted`.
4. A bitmap's length differs from `ceil(stripes × n / 8)`, an index is `≥ stripes × n`, or the peer already announced an index on this session → close with `Row16BadHaveIndex`.
5. The push flag is set, and for some stripe the peer's flagged indices on this session plus the new ones exceed the push bound → close with `Row20BadPushFlags`.
6. The relay flag is set, and the peer is not the block's proposer, or for some stripe its relay-flagged indices plus the new ones exceed `n − k` → close with `Row20BadPushFlags`.
7. Otherwise record the indices as announced by the peer, and as flagged or relayed when the flags say so. Cancel any queued unsent push of those parts to the peer.

### 4.8 `WantEnd` (type 11, stream 12)

Purpose: end one `Want`.
Role: response to `Want`; ends the exchange.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `want_id` | `u32le` | Nonzero |
| 4 | 2 | `sent` | `u16le` | Parts queued for the `Want` |
| 6 | 1 | `reason` | `u8` | `0` Served, `1` UnknownBlock, `2` Retired |

Sender rules:

1. A responder ends every `Want` it did not close for with one `WantEnd`.
2. The responder queues the `WantEnd` behind every `Part` it queued for that `Want`.
3. `sent` is the number of parts it queued for the `Want`, including parts it cancelled later.

Receiver rules (in check order):

1. `want_id` is zero, or `reason` is above 2 → close with `Row2Decode`.
2. No live outgoing `Want` on the session has this `want_id` → close with `Row18BadWantEnd`.
3. `sent` exceeds the number of slots the `Want` requested, or is below the number of parts this node attributed to it → close with `Row18BadWantEnd`.
4. Otherwise end the reservation. The requester may ask other peers for the slots it did not receive.

Example (`want_id = 1`, `sent = 0`, `reason = 1` `UnknownBlock`; complete frame with 8-byte header): `0b0000000700000001000000000001`.

## 5. Protocol

### 5.1 Session lifecycle

1. Either side opens the session. A node runs at most one BPv1 session per peer `NodeId`. A new session with the same `NodeId` replaces the old one, and the node ends the old one.
2. A node with `max_sessions` live sessions refuses a session from a new peer without a fault.
3. When a session starts, the node publishes to it every admitted block that is not retired, with the parts it holds. The session then sends `HeaderMeta` under the rules of section 4.2 and announces every held part with a plain `Have` (section 5.5), except the parts of a block this node mined (section 5.4). It pushes none of them, even when this node is their holder.
4. When a session ends, the node releases all of its session-scoped state (section 6.9). The node also releases the session's pull claims and expected pushes, and plans those parts again.
5. The node keeps a peer's path estimate, its announcements and its `BlockDone` records while another session of the same `NodeId` is live, and drops them when the last one ends.

### 5.2 Metadata admission

Node-wide admission processes each `HeaderMeta` copy that a session hands over (rule 5 of section 4.2).
To **reject** a copy is to tell its session, without a fault, that the node dropped the block's metadata. The session then treats later data from that peer for the block under the dropped-metadata rules of section 5.7.

1. The coding is not valid for the copy (section 4.1.1) → close the sender's session with `Row4BadMetaOrCommitment`.
2. The block is retired → reject the copy. The block is admitted → ignore the copy.
3. The block's metadata is admitting or pending → record the sender as a later sender. A later copy equal to the first one joins its senders. A differing copy becomes an **alternate**, which the node keeps while it fits the metadata budget (section 6.7) and otherwise does not keep. Stop.
4. The admitting budget is full → reject the copy.
5. Take the body claim on the block until now plus 15 s (section 6.8), then submit the header to the header chain ([04](04-reactor-header-sync.md)).
6. The header chain answers:
   - **Admitted at height `h`**: when `h` is outside the window, release the claim and reject every copy. Otherwise run the BPv1 commitment check (section 4.1.8) for `h`.
   - **Parent missing**: section 5.3.
   - **Peer-invalid**: release the claim, and close every session that sent any copy with `Row3InvalidHeader`. The block ID hashes only the header, so every copy carries the invalid header.
   - **Local error**: release the claim and reject every copy.
7. The BPv1 commitment check fails → close the first sender and every sender of an equal copy with `Row4BadMetaOrCommitment`. Then check the oldest kept alternate the same way. When no alternate is left, release the claim and reject the senders whose copies the node did not keep.
8. The BPv1 commitment check passes:
   - The node mined the block meanwhile → release the claim. Stop.
   - `h` left the window meanwhile → release the claim and reject every copy.
   - The block is already the verified tip → release the claim and record the block as retired.
   - No block place is free (section 6.2) → release the claim and reject every copy.
   - Otherwise admit the block: extend the claim to now plus 15 s, publish the admission to every session, and start collection. A block with an empty body assembles at once.

A conformant node forwards only metadata it admitted, so a conformant peer's copy never fails the coding or BPv1 commitment check.

### 5.3 Metadata with a missing parent

When the header chain lacks the parent, the node runs four checks before it keeps the metadata, in this order:

1. The binding check (section 4.1.8) passes, and the coinbase carries a BIP 34 height. Failure → close the first sender and every sender of an equal copy with `Row4BadMetaOrCommitment`.
2. The coinbase height lies above `top` and at most 16 above it. Otherwise → reject without fault.
3. The header's target decodes and does not exceed the network's proof-of-work limit, the header hash meets the target, and the Equihash solution is valid. On a network whose configuration disables proof of work (Regtest does; Mainnet and the default Testnet never do), the node checks only that the target decodes within the limit and that the Equihash solution has the network's solution size. It skips the hash comparison and the solution check. Failure → close every sender with `Row3InvalidHeader`.
4. Let `b` be the best header height and `h` the coinbase height. The target does not exceed the highest target that difficulty adjustment allows at `h`: start from the largest target among the best header and its predecessors in the widest averaging window, and replace it `h − b` times by `x + floor(x × 32 / 100)`, capped at the proof-of-work limit. Otherwise → reject without fault. Check 4 does not apply when `h ≤ b`, where the Testnet minimum-difficulty rule is active, or when the best header height is below the widest averaging window.

Reason for the order: check 3 costs the sender a valid Equihash solution, so a check-4 drop is never free.

The node holds the copy as pending metadata while the checks run. When the pending budget (section 6.7) refuses it, the node rejects the copy. A copy that passes waits as pending metadata until the best header becomes its parent or the block itself, and then retries admission (section 5.2 from step 4). When the best header moved while the copy was in header admission or in its checks, and the copy is less than 15 s old, the node retries admission at once. A retried copy whose parent is still missing waits as pending metadata without running the checks again.
A binding failure of the first copy moves the check to the oldest kept alternate, as in step 7 of section 5.2.
Pending metadata older than 15 s is rejected.

### 5.4 Proposer duties

1. When it builds a mining template at a height where NU7 is active and at least one BPv1 session is live, the proposer derives the coding, encodes the body, builds the part tree, and puts the BPv1 commitment output with `C` (its own `NodeId` as `proposer_node`) in the coinbase.
2. When a block is solved, the proposer checks that the block's coinbase carries a BPv1 commitment output whose `C` matches a prepared encoding, and that the binding check passes. Otherwise it publishes the block through other paths only.
3. The proposer admits the block as its own, then sends `HeaderMeta` and `BlockDone` to every session.
4. The proposer plans seed parts (section 6.4) and queues, on each chosen peer's data stream, one flagged `Have` per group of seed parts followed by the seed parts themselves. Seed parts for which the peer becomes a holder carry flags `0x03`; other seed parts carry `0x01`.
5. The proposer never sends an unflagged `Have`, never pulls, and serves any `Want` for its block.
6. When the node's own commit of a block it mined fails, the node retires the block (section 5.7).

### 5.5 Relay duties

For an admitted block, a node does the following.

1. Forward the metadata (section 4.2).
2. After it stores a verified part, or regenerates one after a passed re-encode check:
   - When the node is not a holder for the part, it announces the part with a plain `Have` to every peer that may still want it (section 6.3).
   - When the node is a holder for the part, it pushes the part, behind a flagged `Have` (`0x01`), to every peer that is not the proposer, that may still want the part, and to which it has not sent the part. It pushes at most `n − k` parts per stripe to each peer. A peer beyond that bound gets no `Have` for the part from this node.
   - It announces the part to the proposer with a plain `Have` unless it received the part from the proposer on this session or has already announced the part to the proposer on this session.
3. A peer **may still want** a part when the peer has not sent `BlockDone` or `StripeDone` for it, has not announced or sent it, has not been announced it on this session, and does not hold or has not been sent `k` parts of its stripe. A part sent under a `Want` but not announced still counts as wanted.
4. Send `StripeDone` when a stripe reaches `k` parts, and `BlockDone` after assembly.
5. Toward the proposer, `Have`s are not paced, and the proposer's `BlockDone` does not stop them.

A relay forwards a part after its proof verifies, before it rebuilds or verifies the block.
The proof binds the part to the part root, the BPv1 commitment binds the part root to the coinbase, and the header's proof of work binds the coinbase.

### 5.6 Early records

A message that names a block the session has not admitted is **early**.

1. **Data early record.** A `Part` or `Have` behind the peer's admitting metadata waits in the session's data early record, charged by its size (section 6.7). A frame that does not fit is dropped. A dropped push-flagged `Have` leaves a lost-flag mark for its block (rule 5 of section 4.6).
2. While the data early record lacks room for one largest `Part`, the session stops reading the data stream. It keeps reading when the peer's metadata for some block waits for a parent, because the parent's `HeaderMeta` may come on the same stream.
3. **Control early record.** `StripeDone` and `BlockDone` for an unadmitted block wait in the control early record, which never stops control reads and has no age limit. A `BlockDone` replaces the block's held `StripeDone`s. When the record is full, the oldest `StripeDone` leaves; with no `StripeDone` held, a new `StripeDone` drops and a new `BlockDone` replaces the oldest entry.
4. When the session admits the block, it replays the block's held control messages, then its held data, through the receiver rules of section 4.
5. When the node rejects the peer's metadata, the session drops the block's held data and charges it to the dropped-metadata allowance. The held control messages stay, because another peer's copy can still admit the block.
6. A data entry older than `early_age_ms` leaves the record.

### 5.7 Retired blocks and dropped metadata

1. When the node retires a block, every session replaces its state for the block with two counters: parts the peer may still send (total parts minus parts received from it) and indices the peer may still announce (total parts minus indices it announced). A session that never admitted the block starts both at `stripes × n`.
2. On retirement, the session cancels the block's queued `Part`s and `Have`s. A `WantEnd` that the session already queued stays queued with its `sent` count. The session ends each live incoming `Want` for the block that has no queued `WantEnd` with `sent = 0` and reason `Retired`.
3. The node keeps the retired record while `top ≤ height + 32`. Then each session forgets the counters. When the block's metadata crossed the session in either direction, the session marks the metadata as dropped; otherwise later data for the block closes with `Row21DataBeforeHeaderMeta`.
4. Each session keeps one **dropped-metadata allowance** for parts and one for indices, shared by every block whose metadata it dropped. Each starts at `4 × 86 = 344` and gains 86 for each height that `top` rises, up to 344. A push-flagged `Have` that the allowance pays for and drops leaves a lost-flag mark for its block (rule 5 of section 4.6).

Reason: a conformant peer retires a block at about the same height as this node, and sends at most one block's parts per height, so the counters bound late traffic without closing conformant peers.

### 5.8 Completion

1. A stripe that holds `k` parts, padding counted, stops pulling. The node sends `StripeDone` to every session.
2. When the `k` parts are all source parts, the stripe is ready for assembly at once. The node still re-encodes its parity and checks the stripe root before it serves the regenerated parts.
3. Otherwise the node decodes the missing source parts from the `k` parts, zeroes each restored source payload beyond its `wire_len`, re-encodes every parity part, and rebuilds the stripe root. A root that differs from the admitted stripe root, or held parts with different stripe roots, fail the check.
4. A failed check sends the block to block-sync fallback and retires it.
5. When every stripe is ready, the node assembles `header ‖ CompactSize(tx_count) ‖ coinbase ‖ body` from the source payloads. Assembly fails when a byte past `body_bytes` is nonzero, when the result exceeds 2,000,000 B, or when it does not parse as one block with `tx_count` transactions and no trailing bytes.
6. After a successful assembly the node sends `BlockDone` to every session and submits the block to the verifier ([09](09-node-integration-and-dual-stack.md)). A failed assembly counts as a root mismatch.
7. The verifier's answer decides:
   - valid or duplicate → the block is done, and the node releases its body claim as committed;
   - root mismatch → block-sync fallback, then retirement;
   - local capacity while the block's height is above the verified tip plus 1 → the node keeps the block. It resubmits the block when the block's parent becomes the verified tip. It goes to block-sync fallback when the verified tip reaches the block's height minus 1 with another hash, or any greater height;
   - local capacity otherwise → block-sync fallback;
   - invalid → retirement.

### 5.9 Pull exchange

1. The requester sends a `Want` for slots that the planner granted to one peer (section 6.5).
2. A part arriving under a `Want` counts toward it once. `WantEnd` closes the reservation.
3. When the `Want` has waited `2 ×` the estimated arrival time that the node computed when it sent the `Want`, the requester releases the unreceived slots to the planner, so other peers may serve them, and marks the peer as tried for them. It does this at most once per slot of a block, and not after the hard deadline. The `Want` stays live.
4. At the hard deadline, `8 s` plus the session's outstanding requested bytes (this `Want` included) at 100,000 B/s, counted from when the node sent the `Want`, the requester releases the unreceived slots and marks the peer as tried for them. The `Want` stays live and its parts still count against the session's 64 requested parts (`PULL_WINDOW`).
5. The responder skips parts the requester already has (rule 9 of section 4.3), so `sent` may be below the requested count.

### 5.10 Stalls

A session **stalls** when it has live outgoing `Want`s and no part under a `Want` and no `WantEnd` arrives for `4 × (8 s + outstanding_bytes / 100,000 B/s)`, where `outstanding_bytes` counts the unreceived requested parts at `S` each.
The shortest stall time is 32 s.

1. On the first stall in a session, the node sends no `Want` on the session for 30 s (a **pull pause**). The session and the connection stay up.
2. On a second stall in the same session, the node closes the connection as a neutral close.
3. When a control frame waits `4 × (8 s + frame_bytes / 100,000 B/s)` to enter the transport's queue, the node closes the connection as a neutral close.

A stall never causes a fault close.
These rules replace the default escalation of [02](02-handshake-sessions-and-regulation.md); Appendix B, note 3 states how they differ.

## 6. Local policy

### 6.1 Window and metadata grace

BPv1 computes the window and the metadata grace, and publishes both to the shared body claims of [09](09-node-integration-and-dual-stack.md).

- **Verified tip.** The node sets the verified tip height and hash from each committed snapshot of the chain. The verified tip may move down after a reorganization.
- **Top.** `top` starts at 0. It rises to the verified tip height when that changes, to the best header height when the header chain's best header changes, and to the height of each block this node mines. It never falls. Each rise retires the blocks that leave the window.
- **Window.** The window is the heights `h` with `top − 16 < h ≤ verified tip + 16`. The lower bound saturates at 0.
- **Empty window.** While the node catches up, header sync raises `top` far above the verified tip, and the window holds no height. BPv1 admits nothing then, and block sync fetches every block.
- **RTT sample.** The median RTT is the median of the transport's minimum RTT over peers with a measured path, or 0 when none is measured. The node reads the path estimates every 50 ms (section 6.5).
- **Metadata grace.** The metadata grace is `min(1 s, 2 × median RTT + 250 ms)`: one round trip for the header to reach this node, one for the metadata, and 250 ms for local scheduling. The 1 s ceiling stops a peer that delays its packets from raising the metadata grace without bound.
- **Publication.** After each change to its node-scoped block state (section 6.9), the node publishes the window and the metadata grace when either changed since the last publication. It publishes them under the lock that guards that state, before it applies the change's body claim updates. Until BPv1's first publication, the shared body claims hold no window, and block sync and header sync place no grace hold.
- **Live peers.** The node also tells the shared body claims which peers have a live BPv1 session. Header sync places a grace hold only for a header from such a peer ([04](04-reactor-header-sync.md)).
- **Grace hold.** Block sync and header sync place a grace hold on a block in the window when they learn its header before BPv1's metadata arrives ([04](04-reactor-header-sync.md), [05](05-reactor-block-sync.md)). The hold lasts one metadata grace. BPv1's body claim replaces it.

### 6.2 Concurrent blocks

- At most `max_concurrent_blocks` (4) blocks are admitted and not retired.
- A newly admitted block that finds all block places taken retires the lowest done block, else the lowest block in block-sync fallback.
- When neither exists and the new block's parent is the verified tip at height verified tip + 1, the node retires the highest collecting or verifying block above it.
- Otherwise the node rejects the new block, and block sync fetches it.
- A block this node mines always takes a block place. It retires the lowest collecting or verifying block when no other block place frees.

### 6.3 Announcement pacing

- At admission the node picks the block's **initial group** among its peers other than the proposer. Its size is 64 for a body of at most 102,400 B, 32 for a body of at least 1,572,864 B, and linear between. Peers rank by the estimated time to send them one part, with ties in random order. Every fourth position in the ranking takes a random remaining peer.
- The initial group hears of each verified part at once. Every other peer hears at admission plus `advert_delay` (500 ms), in one batch of the parts it may still want.
- `Have`s batch up to 32 indices or 2 ms.
- Flagged `Have`s, `Have`s to the proposer, seed parts and repair are not paced.

### 6.4 Seed plan

The proposer plans seed parts once, when the block is solved, over the peers with a live BPv1 session.

1. Let `P` be the summed `wire_len` of the block's non-padding parts, parity parts included, and `N` the number of live peers. A peer is **eligible** when its estimated time to receive `ceil(P / N)` bytes from the proposer (its RTT plus `ceil(P / N)` bytes at the proposer's send rate to it) is at most twice the median of that time over all `N` peers.
2. Deal 1 gives every non-padding part once to the eligible peer whose onward push would finish first, as a seed part with the relay flag. Each peer takes at most `min(n − k, ceil(real / eligible))` such seed parts per stripe, where `real` counts the stripe's non-padding parts. A part left when every peer is at its cap goes to the earliest peer without the relay flag.
3. With two or more eligible peers, deal 2 copies parts, without the relay flag, to the next-earliest peer until the loss of any one peer still leaves every stripe `k` distinct parts at the others.
4. `proposer_direct_copies` (default off) adds deal 3: direct copies of parts a peer lacks, released only while its data writer is idle.
5. `proposer_source_first_push` (default off) pushes only source parts in deal 1 and sends each stripe's parity, without the relay flag, to one peer.

The cap in deal 1 keeps any `floor((n − k) / cap)` withholding holders from taking more than `n − k` parts of a stripe, so the other holders still push `k`.

### 6.5 Pull planning

- The node estimates each peer's arrival time for `b` bytes behind `a` bytes the peer already owes as `now + RTT + (a + b) / rate`. RTT is the transport's minimum RTT. The rate is the larger of the transport's delivery rate and the peer's windowed sample maximum. When a `WantEnd` arrives, the node takes one sample: `bytes / max(t_last − t_sent − RTT, t_last − t_first, 1 ms)`. `bytes` sums the frame payload lengths of the parts attributed to the `Want`. `t_sent` is when the node queued the `Want`; `t_first` and `t_last` are when the first and last attributed parts arrived. The node keeps the maximum in two periods of 1,200 s, the current period and the previous one. A sample less than 1,200 s after the current period's start joins that period. A sample 1,200 s to 2,400 s after it makes the current period the previous one and starts a new current period 1,200 s after the old one's start. A later sample clears both. The windowed maximum is the larger of the two periods. A sample with no later sample counts until the peer's last session ends. A missing value uses the median over measured peers, or `(0 ms, 100,000 B/s)` when none is measured.
- The node polls the transport's path estimates every 50 ms.
- For each stripe short of `k` held or expected parts, the planner grants one slot at a time to the pair of untried announcer and unclaimed slot with the earliest arrival. Source slots win ties.
- A peer takes no grant that would raise its owed bytes above `max(2 × S, 2 × rate × RTT)`, or its outstanding requested parts above 64.
- In a repair round, every peer that sent `BlockDone`, including the proposer, can also serve any slot.
- Slots that a peer flagged for push count as expected until they arrive or turn late at `2 ×` their estimated arrival. A late push releases its slots once and marks the peer as tried for them.

### 6.6 Repair and block-sync fallback

- The **stall base** is `2 × max(1 ms, median RTT + S / median rate)`.
- A collecting block starts a repair round when `stall base × 2^min(r, 16)` has passed since the latest of its admission, its last part and its last repair round, where `r` is the number of repair rounds so far. The round clears the pull claims, expected pushes and tried marks of every stripe that is not yet decoded, then plans those stripes again.
- The first repair round releases the body claim, so block sync may fetch the block at the same time.
- A block still collecting 15 s after admission goes to block-sync fallback. A block still verifying 120 s after its first submission goes to block-sync fallback. Neither deadline moves.
- Block-sync fallback releases the body claim and stops pulls. A block in block-sync fallback keeps its parts and serves them, unless the block-sync fallback came from a failed re-encode check or a root mismatch, which retire it.
- When a block that is collecting or in block-sync fallback becomes the verified tip through block sync, the node retires it. A collecting block first releases its body claim as committed.
- A block's state only moves forward: collecting (repair rounds included), then verifying, then done or block-sync fallback, then retired. A block this node mines starts as done. A block may skip a state, but it never returns to an earlier one.

### 6.7 Buffers and concurrency

- **Part buffer.** Before it verifies a peer's part, the node charges the frame payload plus the zeros that pad the part to `S` against `part_retention_budget_bytes` (32 MiB). A part that does not fit drops without fault. A stored part keeps its charge until the block retires.
- **Data early record.** Per session, at most `early_peer_bytes_cap` (132,170 B). A `Part` costs its frame payload length. A `Have` costs `max(frame payload length, 4 × count + 32)`. Reads stop while less than 66,085 B is free.
- **Control early record.** Per session, at most 64 entries.
- **Admitting metadata.** At most 64 entries and 8 MiB of first copies, not counting pending metadata. Alternates use only room that first copies do not need and give way largest first.
- **Pending metadata.** At most 64 entries, 8 MiB and 4 entries per peer. While the budget is full, the other peer that holds the most entries, then the most bytes, loses its oldest entry when it holds more than the sender would hold with the new entry; otherwise the node rejects the new entry.
- A metadata entry costs header bytes plus coinbase bytes plus 32 B per sibling plus 128 B.
- **Workers.** At most `verify_concurrency` (8) part proofs and `decode_concurrency` (2) stripe decodes or checks run at once.
- **Proposer encodings.** The proposer keeps at most 4 prepared encodings. For each encoding it keeps the light-client roots of its 4 newest templates, so that a block solved on any of them passes step 4 of the binding check (section 5.4). All templates of one encoding carry the same BPv1 commitment.
- **Held output.** Each session holds at most one encoded frame per stream outside the output share, 2,006,345 B in all.

### 6.8 Body claims

This section lists BPv1's operations on the shared body claims ([09](09-node-integration-and-dual-stack.md)). Each release names one of the reasons in [09](09-node-integration-and-dual-stack.md), section "Operations", rule 3:

| Event | Action |
|---|---|
| Metadata enters admission (section 5.2, step 5) | Take the body claim on the block until now plus 15 s |
| Block admitted | Extend the claim to now plus 15 s |
| Block assembled and submitted | Extend the claim to now plus 120 s |
| Verifier answers valid or duplicate; the node mined the block during admission; admission finds the block already the verified tip; a collecting block became the verified tip | Release as committed |
| First repair round; block-sync fallback; admission rejected the metadata after the claim | Release as block-sync fallback |
| Metadata becomes pending metadata (section 5.3), or retries admission at once | Release as pending metadata; the retry claims again. When the pending budget refuses the entry, release as block-sync fallback |
| Header invalid; block retired | Release as retired |
| Every copy failed the BPv1 commitment check | Release as failed metadata |

A claim can fail ([09](09-node-integration-and-dual-stack.md), section "Operations", rule 1). BPv1 ignores the result: admission continues, and BPv1 extends and releases at the same events whether or not the claim exists. 09 defines what an extension or a release does without a live claim.

### 6.9 State scope

| State | Scope |
|---|---|
| Per-block marks for the peer (sent, received, announced, flagged, done), pending `Have`s, early records, lost-flag marks, retired counters, dropped-metadata marks and allowance, outgoing and incoming `Want`s, pull pause and first-stall record; the peer's path estimate, announcements and `BlockDone` records (kept while another session of the same `NodeId` is live, section 5.1) | Session |
| None | Connection |
| Admitted and retired blocks, stored parts and part charges, pull claims and expected pushes, metadata admission and pending tables, proposer encodings, window | Node |

## 7. Closes

Every fault close names one `Bpv1CloseRow` and the stream it was read on.

| Row | Trigger | Check point |
|---|---|---|
| `Row1FrameHeader` | `Have` flags outside `0x00`, `0x01`, `0x03` (with or without `0x04`) | `Have` decode |
| `Row2Decode` | Any other layout failure, out-of-range field or trailing byte; a `HeaderMeta` header that does not parse | Decode |
| `Row3InvalidHeader` | The header chain finds the header invalid, or check 3 of section 5.3 fails. Every session that sent a copy closes. | Header admission |
| `Row4BadMetaOrCommitment` | The coding is invalid (the sender closes); the BPv1 commitment check or the missing-parent binding check fails (every sender of an equal copy closes) | Admission |
| `Row5DuplicateHeaderMeta` | A second `HeaderMeta` for a block on one session while the session holds the block | `HeaderMeta` receipt |
| `Row8BadWantRange` | A `Want` stripe or slot out of range for an admitted block | `Want` serve |
| `Row9WantReservationViolation` | A reused live `want_id`, an overlapping live set, or a 129th live `Want` | `Want` receipt |
| `Row10BadStripeDone` | A `StripeDone` stripe out of range, or a repeat | `StripeDone` receipt |
| `Row11DuplicateBlockDone` | A repeated `BlockDone` | `BlockDone` receipt |
| `Row13BadPartIndexOrProof` | A `Part` index out of range, a wrong length, a wrong depth or a failed proof | `Part` prefix; proof check |
| `Row14UnwantedOrDuplicatePart` | A repeated or unauthorized `Part` | `Part` prefix |
| `Row15RetiredCounterExhausted` | A `Part` or `Have` beyond a retired counter or the dropped-metadata allowance | Early handling |
| `Row16BadHaveIndex` | A `Have` index out of range or repeated, or a bitmap of the wrong length | `Have` receipt |
| `Row18BadWantEnd` | A `WantEnd` for no live `Want`, or a `sent` count out of bounds | `WantEnd` receipt |
| `Row20BadPushFlags` | Push flags over the push bound, or a relay flag from a non-proposer or over `n − k` | `Have` receipt |
| `Row21DataBeforeHeaderMeta` | A `Part` or `Have` for a block whose metadata never crossed the session | Early handling |

Rows 6, 7, 12, 17 and 19 are unassigned.
A fault close closes the whole connection.

Generic rows that BPv1 streams trigger (see the `REG_CLOSE_*` rows in [02](02-handshake-sessions-and-regulation.md)): `REG_CLOSE_1` to `REG_CLOSE_4` in the header check. `REG_CLOSE_5` to `REG_CLOSE_9` never fire (section 3).

Neutral outcomes:

| Event | Outcome |
|---|---|
| Rejected metadata, window miss, full budget, no free block place | Reject without fault (section 5.2) |
| A part after this node's `StripeDone`/`BlockDone`, a late part or `Have` within its counter, a duplicate valid part from another peer | Drop |
| A local capacity refusal of a part | Drop |
| First stall in a session | Pulls from the peer stop for 30 s |
| Second stall in a session, or a stalled control write | Neutral close of the connection |
| A full session table | The session ends without a fault |

## 8. Constants and configuration

| Name | Value | Kind |
|---|---|---|
| Capability bit | `1 << 13` (`1 << 12` retired) | Wire |
| Stream kinds, version | `11` control, `12` data; version `2` | Wire |
| `CONTROL_FRAME_CAP`, `DATA_FRAME_CAP` | 59 B, 2,006,286 B | Wire |
| Receive and output share | 512 KiB control, 8 MiB data | Local |
| Queue depths (in / out) | control 128 / 128; data 128 / 2 | Local |
| Profile ID, codec ID | 2, 2 | Wire |
| `S_MIN`, `S_MAX`, `PART_ALIGN` | 4,096 B, 65,536 B, 64 B | Wire |
| `STRIPE_K`, `MAX_N`, `MAX_STRIPES`, `MAX_PROOF_DEPTH` | 64, 86, 512, 16 | Wire |
| `MAX_HAVE_INDICES`, largest `Have` bitmap | 4,096; 5,504 B | Wire |
| `MAX_HEADER_BYTES`, `MAX_COINBASE_BYTES` | 4,096 B, 2,000,000 B | Wire |
| Largest block (`max_block_bytes`) | 2,000,000 B | Wire |
| Sibling lists per binding path | 0 to 32 | Wire |
| `WANT_BITMAP_BYTES` | 11 | Wire |
| `MAX_WANTS_INFLIGHT` | 64; close above 128 live | Wire |
| BPv1 commitment script prefix | `6A 23 42 50 01`; script 37 B | Wire |
| `PROPAGATION_DEPTH` | 16 | Wire (window) |
| Retired record lifetime | while `top ≤ height + 32` | Wire (late counters) |
| Dropped-metadata allowance | 344 parts and indices; +86 per height | Wire |
| Cadences | `HeaderMeta` 4,802 / 62.5 ms / 125 ms; `StripeDone`, `BlockDone` 60,002 / 5 ms / 10 ms; `Have` 300,002 / 1 ms / 2 ms | Recorded only |
| `HAVE_FLUSH_COUNT`, `HAVE_FLUSH_INTERVAL` | 32, 2 ms | Local |
| `PULL_WINDOW` | 64 parts per session | Local |
| `REQUEST_BASE_TIMEOUT`, `REQUEST_MIN_RATE_BPS` | 8 s, 100,000 B/s | Local |
| Stall time | `4 × (8 s + bytes / 100,000 B/s)`, at least 32 s | Local |
| `LIVENESS_COOLDOWN` | 30 s | Local |
| `SLOW_X` | 2 | Local |
| `RECONSTRUCTION_DEADLINE`, `VERIFY_DEADLINE` | 15 s, 120 s | Local |
| `META_GRACE_FLOOR`, `META_GRACE_MAX` | 250 ms, 1 s | Local |
| `MAX_ADMITTING_META_COUNT`, `_BYTES` | 64, 8 MiB | Local |
| `MAX_PENDING_META_COUNT`, `_BYTES`, `_PER_PEER`, `PENDING_META_AGE` | 64, 8 MiB, 4, 15 s | Local |
| Target bound step (`MAX_ADJUST_DOWN_PERCENT`) | 32 % per height | Local |
| `EARLY_CONTROL_CAP` | 64 | Local |
| Lost-flag and dropped-metadata marks | 64 blocks each | Local |
| `PATH_POLL_INTERVAL`, `RATE_WINDOW`, `DEFAULT_UNMEASURED_RATE_BPS` | 50 ms, 1,200 s, 100,000 B/s | Local |
| `MAX_PREPARED_ENCODINGS`, `MAX_COMMITMENTS_PER_BODY` | 4 encodings; 4 template light-client roots per encoding | Local |
| `COPY_BATCH` | 8 direct copies per release | Local |
| `ADVERT_RANDOM_INTERVAL` | 4 | Local |
| `BPV1_SESSION_HELD_OUTPUT_BYTES` | 2,006,345 B | Local |

Configuration (`[network.zakura.bpv1]`):

| Key | Default | Validation |
|---|---|---|
| `enabled` | `true` | — |
| `proposer_direct_copies` | `false` | — |
| `proposer_source_first_push` | `false` | — |
| `max_sessions` | 102, one for every connection a default node admits | > 0 |
| `max_concurrent_blocks` | 4 | > 0 |
| `early_peer_bytes_cap` | 132,170 B (two largest `Part` payloads) | > 0 |
| `early_age_ms` | 10,000 ms | None (Appendix B, note 7) |
| `part_retention_budget_bytes` | 33,554,432 B: `max(32 MiB, 4 × 86 × 65,536)` | > 0 |
| `verify_concurrency` | 8 | > 0 |
| `decode_concurrency` | 2 | > 0 |

Announcement pacing reads `[network]`: `advert_window_small_block` 64, `advert_window_full_block` 32, `advert_window_small_size_bytes` 102,400, `advert_window_full_size_bytes` 1,572,864, `advert_delay` 500 ms.

## 9. Invariants

1. A node sends at most one `HeaderMeta` per block per session. It sends none on a session on which it received the block's metadata, unless it rejected that copy.
2. On the data stream, a node writes a block's `HeaderMeta` before any `Part` or `Have` of the block, unless the peer sent the metadata first.
3. A flagged `Have` precedes every `Part` it flags on the data stream.
4. A `WantEnd` follows every `Part` queued for its `Want`.
5. A node sends each part at most once per session, never to the peer it received the part from, and never a padding part.
6. A node announces each index at most once per session.
7. Per stripe and session, flagged indices stay within the push bound, and only the proposer sets the relay flag, on at most `n − k` indices.
8. A session has at most 64 live outgoing `Want`s and at most 64 outstanding requested parts, and live `Want`s for one block and stripe have disjoint sets.
9. A node stores and forwards a peer's part only after its proof verifies against the admitted part root.
10. A node serves a regenerated part only after its stripe passed the re-encode check.
11. A conformant peer never triggers a `Bpv1CloseRow`.
12. Every admitted block leaves the collecting state within 15 s of admission, and leaves the verifying state within 120 s of its first submission to the verifier. It is then done, in block-sync fallback or retired.
13. A block's state (section 6.6) never moves backward.
14. Charged part bytes never exceed `part_retention_budget_bytes`.
15. The node never admits a block outside the window.
16. A session's end releases all its session-scoped state and every pull claim and expected push it held.

## Appendix A. Source map

Paths are under `crates/zakura-network/src/zakura/bpv1/` unless noted.

| Section | Code |
|---|---|
| §3 Streams | `wire.rs` (`BPV1_STREAMS`, `BPV1_CONTROL_BUDGET`, `BPV1_DATA_BUDGET`, `CONTROL_FRAME_CAP`, `DATA_FRAME_CAP`, `ZAKURA_CAP_BPV1`); `service.rs` (`session_policy`, `bpv1_service_id`); `crates/zakura-network/src/zakura/transport/message_rule/frame_filter.rs`; `crates/zakura-network/src/zakura/regulation/cadence.rs` |
| §4.1 Shared encodings | `profile.rs` (`Profile::W2`, `derive_coding`, `validate_coding`, `Coding`); `codec.rs` (`encode_body`, `decode_and_check_stripe`); `tree.rs` (`Bpv1Hash`, `encoding_id`, `leaf_hash`, `pad_hash`, `node_hash`, `build_part_tree`, `verify_part_proof`, `VerifiedPart`); `commitment.rs` (`commit_hash`, `CoinbaseBinding`, `verify_commitment`, `verify_txid_path`, `check_block_commitments`, `extract_single_commitment`) |
| §4.2–4.8 Messages | `wire.rs` (`Bpv1Message`, `WantBitmap`, `HaveFlags`, `HaveForm`, `WantEndReason`, `read_part_prefix`, `Bpv1FifoQueue`); `peer.rs` (`PeerState::step` and the `handle_recv_*` functions); `service.rs` (`control_input`, `data_input`, `serve_want`, `parse_and_verify_part_frame`) |
| §5.2–5.3 Admission | `blocks.rs` (`handle_meta_received`, `start_admission`, `handle_header_admitted`, `handle_commitment_checked`, `LaterCopies`, `insert_pending`); `unknown_parent.rs`; `ports.rs` (`HeaderChainAdmissionAdapter`) |
| §5.4 Proposer | `proposer.rs` (`ProposerState`, `seed_plan`, `queue_seeds`); `service.rs` (`Bpv1ProposerHook`) |
| §5.5–5.9 Relay, early records, completion, pull | `peer.rs`; `blocks.rs` (`plan_stripe`, `handle_insert_part`, `handle_stripe_checked`, `maybe_assemble_and_verify`, `handle_verifier_verdict`); `assemble.rs`; `route.rs` |
| §5.10 Stalls | `peer.rs` (`stall_timeout`, `handle_tick`, `ControlStalled`); `service.rs` (`ControlWriter`) |
| §6 Local policy | `blocks.rs` (`window`, `evict_for_slot`, `displace_for_next_block`, `have_group`, `stall_base`, `handle_tick`, `charge_part`); `paths.rs`; `config.rs`; `crates/zakura-network/src/peer/block_gossip.rs` (`advert_window`) |
| §6.8 Body claims | `blocks.rs` (`ClaimRelease`); `ports.rs`; `crates/zakura-node-services/src/body_claims.rs` |
| §7 Closes | `close.rs` (`Bpv1CloseRow`, `Bpv1CloseCause`) |
| §8 Configuration | `config.rs` (`ZakuraBpv1Config`, `HavePacing`); `crates/zakura-network/src/constants.rs` |
| Node wiring | `crates/zakurad/src/commands/start/zakura/bpv1_wiring.rs` (`RouterBlockVerifierAdapter`, `build_bpv1_service`); `crates/zakura-network/src/zakura/node_envelope.rs`; `crates/zakura-network/src/zakura/peer_memory.rs` |

## Appendix B. Implementation notes

1. **`Row1FrameHeader` for a message on the wrong stream is unreachable.** `control_input` and `data_input` close with row 1 for a BPv1 message type that belongs to the other stream. On QUIC the transport's header check rejects that frame first with `REG_CLOSE_2`. This spec requires `REG_CLOSE_2`.
2. **BPv1 records no close cause.** A fault close cancels the connection's token and increments the `zakura.p2p.bpv1.close` metric. A stall close does the same without the metric. Neither calls the connection's close-cause recorder, so the connection's first recorded outcome never names a `Bpv1CloseRow` or `StallPolicy`. This spec requires the rows of section 7; recording them is missing.
3. **Stall state and late-traffic allowances are session-scoped.** The pull pause and the first-stall record live in the session's state, which a reopen builds fresh, so a reopen clears the stall record. The first liveness stall pauses pulls inside the live session instead of retiring it, and a stalled control write closes the connection on its first occurrence. This breaks rule 2 of "State scope" in [00](00-architecture-and-registry.md) and two of the three properties that "Stalls" in [02](02-handshake-sessions-and-regulation.md) requires of a reactor's own escalation. The retired counters and the dropped-metadata allowance are also session-scoped, so a reopen restores the allowance to 344. A reopen also drops the session's dropped-metadata marks, so later data for an earlier block closes with `Row21DataBeforeHeaderMeta` instead of using the new allowance. This spec describes the shipped behavior in sections 5.7, 5.10 and 6.9.
4. **Cadences are recorded only.** The message table declares cadences, but each BPv1 stream has an unpaced row, so no BPv1 reader ever waits on a cadence (section 3).
5. **Prepared encodings are not charged to a budget.** The proposer keeps up to 4 encodings of up to 86 parts of 65,536 B each (about 22.5 MB of payload). Neither the peer memory budget nor the decoded-block pool counts them.
6. **A block this node mines can stay unseeded.** When the node already holds an entry for the block, its own admission of the solved block returns early. A peer that runs Zakura cannot cause this, because only this node's prepared template publishes metadata naming it as proposer. A peer that runs other code and learns the body first can build that metadata and leave the block unseeded. The project accepts this limitation; block sync and legacy relay still deliver the block.
7. **`early_age_ms` has no validation.** `ZakuraBpv1Config::validate` checks every other count and size for zero, but not `early_age_ms`. With 0, every early data entry leaves the record at the next tick.
8. **The wire bounds exceed the W2 geometry.** A valid W2 coding has at most one stripe and a proof depth of at most 7, but the decoders accept up to 16 siblings and 5,504-byte bitmaps. The coding check and rule 4 of section 4.7 reject the excess.
9. **Reference parity encoder.** Zakura computes Codec 2 parity using `reed-solomon-simd` 3.1.0, whose output matches the self-contained GF(2^16) polynomial interpolation formula in section 4.1.3 across all 30,514 parity coefficients for `k = 1..=64`. Any future crate upgrade MUST preserve bit-exact agreement with section 4.1.3 to avoid splitting the network.

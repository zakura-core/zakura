# 04 — Header sync specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/04](../../design/p2p/04-reactor-header-sync.md).

## 1. Scope

Header sync lets a node learn the block headers of its peers' best chains before it downloads the block bodies.
It covers:

- `Status`, which advertises a node's best header, finalized header, chain work and page limits;
- header subscriptions on stream kind 5: the subscriber's `SubscribeHeaders` updates, the publisher's `Headers` pages and the terminal `HeadersOutcome`;
- the encoding of headers, body-size hints and tree aux records inside a page;
- what a publisher sends for each subscription, and the checks a subscriber runs on each page;
- Zakura's local policy: which peer serves which target, how many headers the node holds before validation, the BPv1 hold, the aux repair lane and the serving limits.

Header sync relies on these documents:

- [02](02-handshake-sessions-and-regulation.md) defines the wire primitives, the frame and the stream prelude, the message roles, the header check, cadence, the generic subscription rules (Subscriptions), sessions, open modes, reopen, stalls, the state that survives a reopen, the peer memory budget, the neutral causes and the `REG_CLOSE_*` rows.
- [00](00-architecture-and-registry.md) allocates capability bit 10, stream kind 5, stream version 9, the local send priority and the header-sync service IDs, and defines the stack-wide terms.
- The Zcash protocol specification defines the block header encoding, the block hash, Equihash, block work and the note commitment trees. ZIP 221 defines the per-block shielded transaction counts. ZIP 244 defines the authorizing data root.
- [07](07-reactor-bpv1.md) defines BPv1 and its `HeaderMeta` message.
- [09](09-node-integration-and-dual-stack.md) defines the shared body claims, the sync coordinator that enables header sync, and when the header chain becomes ready.
- [05](05-reactor-block-sync.md) consumes the best header and the body-size hints that header sync delivers.

Header sync does not define header validation.
The node validates every received header under the Zcash consensus rules before the header joins its header chain; this spec states only how the node attributes a validation failure (§6.7).
Header sync does not cover the legacy Zcash header protocol (09).

## 2. Terms

Stack-wide terms are in the glossary of [00](00-architecture-and-registry.md), among them header chain, best header, publisher and subscriber.
Each node runs one publisher and one subscriber on each header-sync session.

| Term | Definition |
|---|---|
| selected chain | The chain of headers from genesis to the best header. |
| finalized header | The highest header of the selected chain that the header chain treats as final. The header chain never replaces the selected chain at or below it. |
| header generation | A counter in the header chain. It advances when the selected chain, the stored header tree, the validation or eligibility state of a stored header, or the finalized header changes. |
| work anchor | The finalized header that a `Status` names. Chain work comparisons count only the headers above it. |
| block work | `floor(2^256 / (T + 1))` for a header whose expanded difficulty threshold is `T` (Zcash protocol specification, "work"). |
| suffix work | The sum of the block work of every header above the work anchor, through the best header. |
| retained | A node retains a header when its header chain stores the header and can read the header's ancestors down to the finalized header. Every header of the selected chain at or below the finalized header is retained. |
| target | The header that a subscription asks for. Every update, page and outcome names it by hash in `initial_target_tip_hash`. |
| target height | The height that the subscriber expects for the target: the `selected_tip_height` of the `Status` that named the target, or the height of a repair target (§6.9). |
| locator | The list of 1 to 13 header hashes that an `Open` carries. Each names a header of the subscriber's selected chain. The list runs from the highest header down, and its first entry is the start of the subscription. |
| common ancestor | The highest locator header that lies on the path from genesis to the target. It can be the target itself. |
| page | One `Headers` message: consecutive headers, each with a body-size hint and, under schema 1, a tree aux record. |
| parent | The header that a page extends: the common ancestor for the first page of a subscription, and the last header of the previous page for every later page. |
| reached | A subscription has reached its target when a locator equals the target, or after the page whose last header is the target. |
| following | The state of a subscription after it reached its target. The publisher then sends the headers that extend its selected chain beyond the last header it sent. |
| schema | The aux encoding of a subscription: schema `0` sends no records, schema `1` sends one tree aux record per header. |
| tree aux record | A 156 B record of note commitment tree roots and shielded transaction counts for one block (§4.1). |
| VCT | Verified commitment trees: the node's note commitment tree state, which the node builds from tree aux records before it has the block bodies. The node later authenticates the records against the `block commitments` field of its headers; that check is outside this spec. |
| aux repair | A subscription that asks a peer for the schema 1 records of a range of the node's own selected chain, because the node found the records it holds there missing or disputed (§6.9). |
| body-size hint | A peer's claim of a block's serialized size. Nothing authenticates it. |
| offer | A peer's latest `Status`, which the node keeps as a target that it may fetch from that peer (§4.2, §6.3). It is not the session offer of [02](02-handshake-sessions-and-regulation.md). |
| round | The work of fetching one target from one peer: an `Open` or a resumed subscription, its grants and pages, and the validation of the received headers. |
| staged header | A received header that the node holds in memory until it validates the round. |
| path lease | The header chain's reservation of serving capacity for one target path. A page read consumes it. An unused lease expires after 30 s (§6.10). |
| continuation cursor | A stored position on a target path, from which a subscription's next page read resumes without walking the ancestry again (§6.10). |

## 3. Streams

Header sync uses one stream per session.

| Property | Value |
|---|---|
| Stream kind, version | 5, 9 (00) |
| Capability bit | 10 (`1 << 10`) |
| Open mode | Initiator only (02 Open modes) |
| Reopen | Yes, under the reopen rules of 02, while header sync wants the peer (§6.2) |
| Stream mode | Persistent, 10 s write timeout |
| Frame cap | 2,097,160 B: the 2 MiB (2,097,152 B) message limit plus the 8 B frame header |
| Header size | 177 B on Regtest; 1,487 B on every other network (§4.1) |
| Message types | 1 to 4 |
| Inbound queue depth | 4 frames |
| Outbound queue depth | The transport's per-stream queue depth (02, "Per-connection limits"): `max_inbound_queue_depth / persistent streams`, at least 1. Header sync sets no lower limit. The serving output budget bounds the unsent pages (§6.10). |
| Receive share per connection | 11,557,919 B; Regtest 13,651,529 B |
| Output share per connection | 10,485,321 B; Regtest 9,736,690 B |
| Limit advertisement | Each end advertises its page limits and schemas in every `Status` (§4.2) |
| Stall | §5.6 |
| Park after a stall | `unproductive_peer_cooldown`, 60 s by default (§8) |

| Type | Name | Payload bytes | Role |
|---:|---|---|---|
| 1 | `Status` | 122 | Announcement. Cadence: send interval 1 s, refill interval 500 ms, capacity 602. |
| 2 | `SubscribeHeaders` | 107..=523 | Subscription: `max_live` 1, credit 4,000 headers and 8,388,608 B (8 MiB), cursor history 4,096, no cadence. |
| 3 | `Headers` | 1,573..=2,096,713; Regtest 263..=1,348,082 | Page of type 2 |
| 4 | `HeadersOutcome` | 41 | Terminal response of type 2 |

Stream 5 also carries rows without a cadence.
So a receiver whose `Status` bucket is empty records the empty bucket and delivers the frame (02 Cadence, rule 5).
§6.3 bounds the work that a `Status` flood causes.

The receive share is the sum of three parts.
02 counts it toward the peer memory budget.

| Part | Mainnet, Testnet | Regtest |
|---|---:|---:|
| The peer's `Status` frames: 602 × 122 B | 73,444 B | 73,444 B |
| As subscriber: one subscription's byte credit plus one largest page | 10,485,321 B | 9,736,690 B |
| As publisher: the peer's unreleased updates, `(4,000 + floor(8,388,608 / smallest schema 0 page) + 1) × 107 B + 523 B` | 999,154 B | 3,841,395 B |
| Total | 11,557,919 B | 13,651,529 B |

Reason for the update part: the update row has no cadence.
Each `Grant` adds at least one header or one smallest page of bytes (§4.3), and the credit window caps what the subscriber can add before the publisher releases more.
So at most `credit objects + credit bytes / smallest page` grants, one `Close` and the next `Open` can wait at the publisher.

The output share is one subscription's byte credit plus one largest page.
Zakura's serving limits reserve more than this share (§6.10).

Regtest is the network whose parameters mark it as Regtest.
Mainnet, Testnet and every configured test network use 1,487 B headers.
Both ends of a connection run the same network (02 Network codes, chain ID and private cohorts), so both ends use the same layout.

## 4. Messages

### 4.1 Shared encodings

Integers are little-endian.
The primitives are those of 02.
Every message must be consumed completely; trailing bytes are a decode error.

#### Block header

A header uses the Zcash block header encoding of the Zcash protocol specification.

| Offset | Size | Field | Type |
|---:|---:|---|---|
| 0 | 4 | version | `u32le` |
| 4 | 32 | previous block hash | `BlockHash` |
| 36 | 32 | Merkle root | `[u8; 32]` |
| 68 | 32 | block commitments | `[u8; 32]` |
| 100 | 4 | time | `u32le` |
| 104 | 4 | difficulty threshold (`nBits`) | `u32le` |
| 108 | 32 | nonce | `[u8; 32]` |
| 140 | var | Equihash solution | `CompactSize` length, then the solution bytes |

Decode rules:

1. A version with bit 31 set is a decode error.
2. A version below 4 is a decode error.
3. The solution is 1,344 B, so a header is 1,487 B (`140 + 3 + 1,344`). On Regtest the solution is 36 B, so a header is 177 B (`140 + 1 + 36`).
4. A header position that does not decode to one header of the network's header size is a decode error.

The block hash of a header is its double SHA-256 digest in Zcash internal byte order. The wire header carries no transaction count prefix.
Decoding checks no consensus rule; §6.7 covers validation.

#### Cursor

A cursor names a position in a subscription.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `height` | `height` | Height of the last header carried |
| 4 | 32 | `hash` | `BlockHash` | Hash of the last header carried |
| 36 | 8 | `headers` | `u64le` | Headers that the subscription carried through this position |
| 44 | 8 | `bytes` | `u64le` | `Headers` payload bytes that the subscription carried through this position |

The **start cursor** of an `Open` is `(height of locator 0, hash of locator 0, 0, 0)`.
The cursor after a page is `(parent height + N, hash of the page's last header, previous headers + N, previous bytes + payload length)`, where `N` is the page's header count and the payload length excludes the frame header.

#### Tree aux record

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `height` | `height` | The block's height |
| 4 | 32 | `sapling_root` | `[u8; 32]` | Sapling note commitment tree root after the block. A canonical encoding of a Jubjub base field element. |
| 36 | 32 | `orchard_root` | `[u8; 32]` | Orchard note commitment tree root after the block. A canonical encoding of a Pallas base field element. |
| 68 | 32 | `ironwood_root` | `[u8; 32]` | Ironwood note commitment tree root after the block. A canonical encoding of a Pallas base field element. |
| 100 | 8 | `sapling_tx_count` | `u64le` | The block's Sapling transaction count as ZIP 221 defines it |
| 108 | 8 | `orchard_tx_count` | `u64le` | The block's Orchard transaction count as ZIP 221 defines it |
| 116 | 8 | `ironwood_tx_count` | `u64le` | The same count for Ironwood |
| 124 | 32 | `auth_data_root` | `[u8; 32]` | The block's ZIP 244 authorizing data root |

A root that is not a canonical field element encoding is a decode error.
Ironwood activates at network upgrade NU6.3. Its tree uses the Orchard construction, so its empty root equals the empty Orchard root (depth 32).

A receiver checks each record of a page against its header after decoding.
A record that fails one of these checks closes the connection with `HSYNC_CLOSE_6`:

1. `height` differs from the height of the header that the record follows.
2. NU5 has no activation height on the network, or the header's height is below it, and `orchard_root` is not the empty Orchard root, `orchard_tx_count` is not 0, or `auth_data_root` is not all zero.
3. NU6.3 has no activation height on the network, or the header's height is below it, and `ironwood_root` is not the empty Ironwood root or `ironwood_tx_count` is not 0.

Tree aux records carry candidate roots that are not authenticated by header sync itself. From Heartwood onward, chain state authenticates applicable history fields against the ZIP 221 history commitment in the next header (keeping a record pending while its proving header is absent) and still verifies every block body; a peer cannot establish the Sapling transaction count before Heartwood or the authorizing data root before NU5 through a header alone.

#### Page sizes

An entry is one header, its 4 B body-size hint and, under schema 1, its 156 B record.

- `entry(schema)` = header size + 4, plus 156 under schema 1.
- `smallest page(schema)` = 82 + `entry(schema)`.
- `capacity(schema, max)` = `floor((max − 82) / entry(schema))`.
- `largest page` = the larger, over both schemas, of `82 + min(capacity(schema, 2,097,152), 4,000) × entry(schema)`.

| Network | Header | Entry, schema 0 / 1 | Smallest page, schema 0 / 1 | Headers in 2 MiB, schema 0 / 1 | Largest page |
|---|---:|---:|---:|---:|---:|
| Mainnet, Testnet | 1,487 B | 1,491 B / 1,647 B | 1,573 B / 1,729 B | 1,406 / 1,273 | 2,096,713 B |
| Regtest | 177 B | 181 B / 337 B | 263 B / 419 B | 4,000 / 4,000 (count limit) | 1,348,082 B |

### 4.2 `Status` (type 1, stream 5)

Purpose: advertises the sender's best header, finalized header, suffix work and page limits.
Role: announcement with the cadence of §3.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 4 | `work_anchor_height` | `height` | At most `selected_tip_height` |
| 4 | 32 | `work_anchor_hash` | `BlockHash` | The sender's finalized header |
| 36 | 4 | `selected_tip_height` | `height` | |
| 40 | 32 | `selected_tip_hash` | `BlockHash` | The sender's best header |
| 72 | 32 | `suffix_cumulative_work` | `[u8; 32]` | Suffix work as a 256-bit little-endian unsigned integer |
| 104 | 4 | `oldest_retained_height` | `height` | At most `selected_tip_height` |
| 108 | 4 | `max_headers_per_response` | `u32le` | 1..=4,000 |
| 112 | 2 | `max_subscriptions` | `u16le` | 1 |
| 114 | 4 | `max_message_bytes` | `u32le` | `smallest page(s)`..=2,097,152, where `s` is 1 when bit 0 of the mask is set and 0 otherwise |
| 118 | 4 | `tree_aux_schema_mask` | `u32le` | Bit `n − 1` advertises schema `n`. Only bit 0 may be set. |

`max_headers_per_response` and `max_message_bytes` are the largest header count and the largest `Headers` payload that the sender sends as publisher.
`oldest_retained_height` is the lowest height that the sender's header chain retains.
Schema 0 needs no bit.

Sender rules:

1. Each end sends `Status` on the schedule of §5.4.
2. A node MUST send the same `max_headers_per_response`, `max_subscriptions`, `max_message_bytes` and `tree_aux_schema_mask` in every `Status` of a session.
3. A node MUST NOT send a page that exceeds the limits of the latest `Status` it sent before the page.
4. Zakura sends: `max_headers_per_response` from configuration, clamped to 1..=4,000 (default 1,000); `max_message_bytes` = `min(L − 8, 2,097,152)`, at least 1,729, where `L` is the node's local `max_frame_bytes` handshake limit (initialized from `max_message_bytes`, 4,194,304 in 02, minus the 8-byte frame header, so Zakura sends 2,097,152); `tree_aux_schema_mask` = 1. Zakura's values stay fixed for the life of the process.

Zakura's publisher bounds a page only by its own `max_message_bytes` and the subscriber's unspent credit, not by the negotiated `max_message_bytes` of the connection (02). When a page exceeds the negotiated value, Zakura's writer refuses the page and the session retires. So a subscriber whose negotiated `max_message_bytes` is below Zakura's largest page (2,096,713 B; Regtest 1,348,082 B) MUST keep its unspent byte credit at or below its negotiated `max_message_bytes`.

Receiver rules (in check order):

1. The payload fails decode or breaks a rule of the table → close with `HSYNC_CLOSE_3`. The receiver computes `smallest page` with its own network's header size.
2. The receiver records `max_headers_per_response` and `max_message_bytes` as the page limits for later pages (§4.4).
3. The receiver keeps the latest `Status` as the peer's offer (§6.3).

A receiver MUST NOT fault a peer for any claim in a `Status` that decodes.
Nothing in a `Status` is authenticated.
An empty cadence bucket never closes the connection (02 Cadence).

### 4.3 `SubscribeHeaders` (type 2, stream 5)

Purpose: opens, renews or closes a header subscription.
Role: subscription (02 Subscriptions) with `max_live` 1, credit 4,000 headers and 8,388,608 B, cursor history 4,096 and no cadence.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `operation` | `u8` | `0` `Open`, `1` `Grant`, `2` `Close` |
| 1 | 8 | `subscription_id` | `u64le` | Nonzero |
| 9 | 4 | `update_sequence` | `u32le` | `0` for `Open`; nonzero for `Grant` and `Close` |
| 13 | 32 | `initial_target_tip_hash` | `BlockHash` | The target |
| 45 | 52 | `acknowledged` | cursor | §4.1 |
| 97 | `1 + 32L` | `locator_hashes` | `List<BlockHash, 0, 13>` | `Open`: 1..=13 distinct hashes. `Grant`, `Close`: empty. |
| `98 + 32L` | 4 | `added_objects` | `u32le` | Headers, at most 4,000 |
| `102 + 32L` | 4 | `added_bytes` | `u32le` | At most 8,388,608 |
| `106 + 32L` | 1 | `tree_aux_schema` | `u8` | `0` or `1` |

The fields carry the values of 02 Subscriptions: `subscription_id` is the key, `operation` the kind, `update_sequence` the sequence, `acknowledged` the acknowledgement and the two `added_*` fields the added credit.
Header sync sets these parameters for the generic rules:

- An object is a header. A page spends its header count as objects and its payload length as bytes.
- The acknowledgement of an `Open` is its start cursor. The acknowledgement of a `Grant` or `Close` is the cursor of the last page whose headers the header chain admitted (§6.7), or the start cursor when it admitted none.

Sender rules:

1. An `Open` MUST carry a `subscription_id` that the subscriber has not used on the session. Zakura counts from 1 and skips 0.
2. An `Open` MUST carry: sequence 0; the target; 1 to 13 distinct locator hashes, highest first; the start cursor, with the height of locator 0; at least 1 header and at least `smallest page(schema)` bytes of credit; and schema 0 or a schema that the publisher's latest `Status` advertises.
3. A `Grant` or `Close` MUST repeat the `Open`'s `subscription_id`, target and schema, MUST carry no locators, and MUST carry the next sequence.
4. A `Grant` MUST add at least 1 header or at least `smallest page(0)` bytes.
5. A `Close` MUST add no credit.
6. A subscriber MUST NOT send an `Open` while its previous subscription on the session waits for its terminal outcome.

Receiver (publisher) rules, in check order:

1. The payload fails decode or breaks a rule of the table, or one of these → close with `HSYNC_CLOSE_4`:
   - `Open`: `acknowledged.hash` differs from locator 0, `acknowledged.headers` or `acknowledged.bytes` is nonzero, `added_objects` is 0, or `added_bytes` is below `smallest page(tree_aux_schema)`;
   - `Grant`: `added_objects` is 0 and `added_bytes` is below `smallest page(0)`;
   - `Close`: `added_objects` or `added_bytes` is nonzero.
2. An `Open` names schema 1 and the publisher does not advertise it → close with `HSYNC_CLOSE_32`.
3. A `Grant` or `Close` for a live subscription names a different target or schema than its `Open` → close with `HSYNC_CLOSE_31`. The publisher does not run this check against a tombstone.
4. The publisher applies the generic publisher rules of 02 Subscriptions. On stream 5 they close with `REG_CLOSE_10`, `REG_CLOSE_12`, `REG_CLOSE_13`, `REG_CLOSE_15` to `REG_CLOSE_19` (§7.2).
5. The publisher applies each update before it reads the next frame of the stream.

The publisher does not check the height in an `Open`'s acknowledgement.
§5.3 states what the publisher sends after an `Open`.

### 4.4 `Headers` (type 3, stream 5)

Purpose: carries consecutive headers of one subscription, with their body-size hints and records.
Role: page of type 2. It spends its header count as objects and its payload length as bytes.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 8 | `subscription_id` | `u64le` | Nonzero |
| 8 | 32 | `initial_target_tip_hash` | `BlockHash` | The subscription's target |
| 40 | 4 | `common_ancestor_height` | `height` | The parent's height |
| 44 | 32 | `common_ancestor_hash` | `BlockHash` | The parent's hash |
| 76 | 4 | `header_count` | `u32le` | `N` in 1..=4,000; `common_ancestor_height + N` at most 2,147,483,647 |
| 80 | 1 | `reaches_initial_target` | `bool` | The marker |
| 81 | 1 | `tree_aux_schema` | `u8` | `0` or `1` |
| 82 | `N × H` | headers | `N` block headers | Ascending heights |
| `82 + N × H` | `N × 4` | body-size hints | `N` × `u32le` | `0` means unknown; at most 2,000,000 |
| `82 + N × (H + 4)` | `N × 156` | records | `N` tree aux records | Present only under schema 1 |

`H` is the network's header size.
The three sections are not interleaved: all headers come first, then all hints, then all records.
The payload after the first 82 B MUST be `N × entry(schema)` bytes.

Sender rules:

1. The page MUST carry the subscription's `subscription_id`, target and schema.
2. The page MUST name its parent in the `common_ancestor_*` fields.
3. Each header's previous block hash MUST be the hash of the header before it; the first header's previous block hash MUST be the parent's hash.
4. `N` MUST NOT exceed the publisher's `max_headers_per_response`, 4,000 or the unspent header credit. The payload MUST NOT exceed the publisher's `max_message_bytes`, the negotiated `max_message_bytes` of the connection (02) or the unspent byte credit.
5. Before the subscription reached its target, the marker MUST be set on the page whose last header is the target and on no other page. After it reached the target, the marker MUST NOT be set.
6. Before the subscription reached its target, a page MUST NOT contain a header above the target or a header whose parent is a locator header other than the common ancestor.
7. Under schema 1, the record of each header MUST describe that header's block (§4.1).
8. A body-size hint MUST be 0 or the block's serialized size in bytes. Zakura sends the size of the block from its own chain state, else a size that another peer delivered with the header, else 0.

Receiver (subscriber) rules, in check order.
Rules 1 and 2 run in the 02 header check, before the receiver reads the payload. Rule 3 runs after the receiver reads the payload and before it decodes it:

1. No subscription is live on the session → close with `REG_CLOSE_6`.
2. No live subscription's unspent credit covers one header and the payload length, or the queued pages exceed the total unspent credit → close with `REG_CLOSE_7`.
3. The payload is larger than the `max_message_bytes` of the latest `Status` → close with `HSYNC_CLOSE_10`.
4. The payload fails decode or breaks a rule of the table or of the block header (§4.1) → close with `HSYNC_CLOSE_5`.
5. A record fails a check of §4.1 → close with `HSYNC_CLOSE_6`.
6. `subscription_id` is not the live subscription → close with `REG_CLOSE_10`.
7. The target differs from the subscription's target → close with `HSYNC_CLOSE_11`.
8. The schema differs from the subscription's schema → close with `HSYNC_CLOSE_12`.
9. First page of the subscription: when a locator equals the target, the parent's height and hash differ from that locator's; otherwise the parent's height and hash match no locator → close with `HSYNC_CLOSE_13`. The receiver takes each locator's height from its own header chain.
10. Later page: the parent's height and hash differ from the previous page's last header → close with `HSYNC_CLOSE_14`.
11. `N` exceeds the `max_headers_per_response` of the latest `Status`, or the payload exceeds its `max_message_bytes` → close with `HSYNC_CLOSE_10`.
12. `N` exceeds the unspent header credit, or the payload exceeds the unspent byte credit → close with `REG_CLOSE_11`.
13. The receiver checks the headers of the page in order. For each header it runs these checks in order and stops at the first failure:
    - The header's previous block hash differs from the hash of the header before it, or from the parent's hash for the first header → close with `HSYNC_CLOSE_15`.
    - The subscription has not reached its target, the header is not the first of the page, and its parent is the target → close with `HSYNC_CLOSE_16`.
    - The subscription has not reached its target, the header is not the first of the page, and its parent is a locator header → close with `HSYNC_CLOSE_17`.
14. The subscription reached its target and the marker is set → close with `HSYNC_CLOSE_20`.
15. The subscription has not reached its target, and the last header is not the target but is a locator header → close with `HSYNC_CLOSE_17`.
16. The subscription has not reached its target, and the last header is not the target but its height is at least the target height → close with `HSYNC_CLOSE_16`.
17. The subscription has not reached its target, the last header is the target, and its height differs from the target height → close with `HSYNC_CLOSE_18`.
18. The subscription has not reached its target, and the marker differs from whether the last header is the target → close with `HSYNC_CLOSE_19`.
19. Otherwise the receiver accepts the page: it spends the page's credit, moves the cursor (§4.1), and marks the subscription reached when the marker is set.

The page limits in rules 3 and 11 come from a `Status` that the peer sent on the session before the page. Sender rule 2 of §4.2 makes every such `Status` carry the same limits.
The receiver accepts pages that cross its own `Close` (02 Subscriptions).
Rules 13 to 18 prove that the page links to a header the subscriber holds and stays on the one path from the common ancestor to the target.
They do not prove that the headers are valid; validation follows (§6.7).

### 4.5 `HeadersOutcome` (type 4, stream 5)

Purpose: ends a subscription and says why.
Role: terminal response of type 2. It spends no credit.

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 8 | `subscription_id` | `u64le` | Nonzero |
| 8 | 32 | `initial_target_tip_hash` | `BlockHash` | The subscription's target |
| 40 | 1 | `outcome` | `u8` | `1`, `2`, `3`, `5`, `6` or `7` |

| Code | Name | Meaning | Legal when |
|---:|---|---|---|
| 1 | `TargetNotRetained` | The publisher does not retain the target. | No page was sent |
| 2 | `NoLocatorIntersection` | No locator lies on the target's path. | No page was sent |
| 3 | `HistoryPruned` | The publisher no longer retains the path to the target, or it has no record for the next header under schema 1. | The subscription has not reached its target |
| 4 | — | Not allocated. A decode error. | Never |
| 5 | `TargetNotSelected` | The publisher retains the target, but its selected chain does not contain it. | No page was sent |
| 6 | `SubscriptionSuperseded` | The publisher's selected chain no longer extends the subscription. | Always |
| 7 | `SubscriptionClosed` | The answer to `Close`. | The subscriber sent `Close` |

"No page was sent" and "reached" refer to the subscription that the outcome ends.

Sender rules:

1. A publisher MUST end every subscription with exactly one outcome, after every page of that subscription (02 Subscriptions).
2. A publisher MUST send a code only when it is legal. Zakura maps a code that is not legal: codes 1, 2 and 5 after a page become 3 when the subscription has not reached its target, and 6 otherwise; code 3 after the target was reached becomes 6.
3. After a `Close`, the publisher sends `SubscriptionClosed`, unless it had already chosen another outcome for the subscription.

Receiver rules (in check order):

1. No subscription is live on the session → close with `REG_CLOSE_6` (header check).
2. The payload fails decode, including `subscription_id` 0 and a code outside the table → close with `HSYNC_CLOSE_7`.
3. `subscription_id` is not the live subscription → close with `REG_CLOSE_10`.
4. The target differs from the subscription's target → close with `HSYNC_CLOSE_11`.
5. The code is not legal for the subscription → close with `HSYNC_CLOSE_21`.
6. Otherwise the subscription ends, and the subscriber may open the next one.

A legal outcome is never a fault.
§6.5 says how Zakura reacts to each code.

Example (`subscription_id = 1`, all-zero target hash, `outcome = 6` `SubscriptionSuperseded`; complete frame with 8-byte header): `04000000290000000100000000000000000000000000000000000000000000000000000000000000000000000000000006`.

## 5. Protocol

### 5.1 Session start

1. Only the connection's initiator opens a header-sync session (02 Open modes). It opens one when header sync wants the peer (§6.2).
2. Each end checks the session when the transport hands it over: the stream version is 9, capability bit 10 is negotiated, and its own outbound queue holds at least 2 frames. A failure closes the connection as a neutral close with cause `IncompatibleConfiguration`.
3. Each end sends `Status` once its header chain has committed state (§5.4).
4. Each end MAY then open one subscription as subscriber, and serves the peer's subscription as publisher. The two directions are independent: a node reads every `SubscribeHeaders` as publisher, and every `Headers` and `HeadersOutcome` as subscriber.

Header sync runs only while the node's header chain is ready and the sync coordinator enables it (00, 09).

### 5.2 Subscriber obligations

1. The subscriber chooses a target. Zakura's ordinary rounds use the `selected_tip_hash` of the peer's latest `Status` on the session, and take its `selected_tip_height` as the target height. Zakura's aux repair uses a header of its own selected chain (§6.9).
2. When a locator equals the target, the locator's height MUST equal the target height.
3. The subscriber keeps the credit window within the row's credit (02 Subscriptions) and grants more as it accepts pages.
4. The subscriber sends `Close` when it no longer wants pages, and waits for the terminal outcome before it opens the next subscription.
5. After a page fails validation, the subscriber acknowledges nothing beyond the last page whose headers the header chain admitted.

§6.4 gives Zakura's credit policy, and §6.11 its locators.

### 5.3 Publisher obligations

After an `Open` passes the checks of §4.3, the publisher serves it as follows.

1. **Target check.** Before the first page, when the target is not its best header, the publisher checks its selected chain. A target that it does not retain ends the subscription with `TargetNotRetained`. A retained target off its selected chain ends it with `TargetNotSelected`.
2. **Common ancestor.** The publisher finds the common ancestor: the highest locator header on the path from genesis to the target. It searches the retained path from the target down to its finalized header, then its finalized chain.
   - The target is not retained → `TargetNotRetained`.
   - No locator lies on the path → `NoLocatorIntersection`.
   - The retained path no longer reaches a locator or the finalized header → `HistoryPruned`.
3. **Reached at `Open`.** When the common ancestor is the target, the publisher sends no page toward the target, and the subscription is following.
4. **Path pages.** The publisher sends pages from the common ancestor to the target, within credit and its own limits. The first page's parent is the common ancestor. Each later page's parent is the last header of the previous page. The page that ends at the target carries the marker. The publisher keeps serving the target's path when its selected chain changes after the first page. When it loses the path, it ends the subscription with the legal outcome (§4.5).
5. **Records.** Under schema 1, the publisher includes a record for every header. It ends a page before the first header for which it has no record. When it has no record for the next header, it ends a subscription that has not reached its target with `HistoryPruned`, and waits for records on a following subscription.
6. **Following.** After the subscription reached its target, the publisher sends pages that extend the last header it sent toward its current best header along its selected chain, within credit. When its selected chain no longer contains the last header it sent, the publisher ends the subscription with `SubscriptionSuperseded`. Zakura ends a following subscription at once when its best header is at or below the height of the last header sent and differs from it. Without credit, Zakura checks each new best header once and ends the subscription with `SubscriptionSuperseded` when the selected chain no longer contains the last header sent.
7. **Close.** After it reads `Close`, the publisher starts no new page. It sends the outcome after the pages it already queued.
8. **No credit, no page.** The publisher sends nothing for a subscription without credit except its terminal outcome.
9. **Delays.** A publisher MAY delay pages while its serving capacity is busy. Header sync has no busy message. The subscriber's request timer covers the delay (§5.6).

Zakura serves the subscriptions of one session in turn, and runs one page read per session at a time.

### 5.4 `Status` schedule

1. A node sends `Status` when the session starts, as soon as its header chain has committed state.
2. After any field of its `Status` changes (the best header, the finalized header, the suffix work or `oldest_retained_height`), a node sends a new `Status` within 2 s of the change, and not sooner than 1 s after its previous `Status` on the connection.
3. A node sends its unchanged `Status` again when `status_refresh_interval` (default 30 s, at least 1 s) has passed since its previous `Status`.
4. When its send queue refuses a `Status`, Zakura tries again after 100 ms, and not sooner than 1 s after its previous `Status`.
5. A node keeps at most one `Status` unwritten and replaces it with a newer value (02 Cadence, sender rule).

The 1 s send interval applies to the connection: a reopened session does not restart it.
The refresh also keeps the connection inside the idle timeout (02 Sender obligations).

### 5.5 Session end

- A session ends under the rules of 02. Every subscription and publication of the session ends with it, and nothing of them survives a reopen.
- The initiator MAY reopen the session after the reopen backoff of 02, when header sync wants the peer (§6.2).
- Connection-scoped state (§6.1) survives a reopen (02 State that survives a reopen).

### 5.6 Stalls

A header-sync session stalls (02 Stalls) when one of these happens:

1. A round's request timer expires while the subscriber waits for pages, `max_unproductive_header_requests` times in a row (default 1). The timer is 30 s. Each expiry charges the peer one **strike**. Progress restarts the timer and clears the strike count (§6.6).
2. The terminal outcome of a `Close` does not arrive within 30 s after the transport wrote the last byte of the `Close`.
3. The transport ends the session because a frame read timed out (02 Header check).

A peer whose `Status` names the node's own best header is never charged, because no round starts toward it.

On a stall, the node applies the escalation of 02 Stalls.
The first stall on a connection retires the session; the second closes the connection as a neutral close with cause `StallPolicy`.
Each stall also parks the peer for `unproductive_peer_cooldown` (60 s): the node opens no session to the peer, and ends any session the peer opens.

A stall is never a fault.

## 6. Local policy

### 6.1 State scope

| Scope | State |
|---|---|
| Node | Header chain; the started rounds and the 4,000-header budget they hold (§6.4); staged headers; locator reads; parks; strike counts of departed peers; `HistoryPruned` backoffs; completed targets; aux repair state; serving capacity |
| Connection | `Status` cadence sender; stall flag; `Status` meter; `Open` walk meter |
| Session | The subscriber's subscription; the publisher's subscriptions and tombstones; the `Status` schedule; the page read in progress |

Each node-scope table keyed by peer identity holds at most `max(serving sessions, 8)` entries.
Serving sessions = `min(max_inbound_peers + max_outbound_peers, max_connections + funded places)` (02, section "Peer memory budget and connection count"), 102 at defaults.
A new entry beyond the limit evicts the entry that ends first. The `HistoryPruned` table first evicts the entries of peers without a session.
A strike count survives a disconnect for `unproductive_peer_cooldown`, so a reconnect does not clear it.

### 6.2 Session admission

1. While the sync coordinator disables header sync (09), the node opens no session as initiator. As acceptor it refuses every session that a peer opens (02, section "Collisions and unwanted sessions"). The node does not offer capability bit 10 until its header chain is ready (09).
2. The node holds at most `max_inbound_peers` sessions on inbound connections and `max_outbound_peers` on outbound connections (256 each by default). A session that replaces the same peer's session in the same direction does not count against the limit.
3. The node ends a session of a parked peer.
4. As initiator, the node waits until the session limit of rule 2 has room in the connection's direction, and for the end of the peer's park, before it opens the session.
5. The node keeps one session per peer identity. A session on a newer connection replaces the older one; a session on an older connection never replaces a newer one.
6. When a session replaces another while the peer's round waits for pages, the remaining time of that round's request timer becomes the timer of the peer's next round on the new session.

### 6.3 Offers

1. **`Status` meter.** The reader of each connection forwards at most 2 `Status` messages back to back to the reactor, then 1 per 500 ms. It holds back at most one `Status`, and a newer one replaces it. A sender that keeps the 1 s send interval never waits.
2. **Eligibility.** The node spends an offer without a round when any of these holds: a `HistoryPruned` pause holds for the peer at the node's current best header (§6.5); the branch from the node's finalized header to the target already completed in the current header generation; the target is the node's best header; the target height is at or below the node's finalized height; or no header fits the negotiated page limits. When the peer has no started round, spending its offer also closes the peer's live subscription.
3. **Priority.** An offer whose work anchor equals the node's finalized header and whose suffix work is below the node's suffix work ranks last. Every other offer ranks normal. A higher work claim earns nothing, because the claim is not authenticated.
4. **Order.** Normal offers go before last-ranked offers. Within a rank, the peer whose turn is oldest goes first. A peer's turn moves to the back when it stages a target.
5. **Ownership.** A target has at most one peer working on it. A peer works on at most one target. At most 16 targets wait for a locator or are active. When 16 targets wait or are active, a normal offer replaces a last-ranked target that still waits for its locator.
6. **Held offers.** An offer that waits for headroom, for one of the 16 target places of rule 5, for a target owned by another peer, for a live subscription's end or for the BPv1 hold stays unspent. An offer from a peer whose round pursues another target also stays unspent. A new `Status` replaces it.
7. **Cached pass.** When an input that can unblock an offer changes, the node examines the unspent offers again in order. It runs at most 32 such passes back to back, then 1 per millisecond. A fresh offer waits for an owed pass rather than overtake an offer that the pass would serve first.
8. **Locator.** The node reads at most 16 locators from its header chain at a time. When the locator already contains the target, the node marks the target complete and opens no subscription.

### 6.4 Header budget and credit

1. The node holds at most 4,000 headers across all rounds: headers that credit may still deliver, plus staged headers and headers under validation.
2. A round's **header grant** is the number of headers that one `Open` or `Grant` lets the peer send.
3. The header grant is the smallest of: 250 (4,000 / 16) for an ordinary round; the peer's `max_headers_per_response`; the node's own; the headers that fit `min(peer max_message_bytes, own max_message_bytes)` under schema 1 when both ends advertise it, and under schema 0 otherwise; 4,000; the durable room; the body window room; and the free budget.
4. Durable room = 65,536 − (best header height − finalized height) − headers claimed by all rounds.
5. Body window = 4,000 − (best header height − verified tip height). Body window room = body window − headers claimed by all rounds. When the body window is below 401 headers and the target lies more than the body window above the best header, the room is 0.
6. The credit window covers the round's staged headers plus its new header grant, at most 4,000 headers. Its byte credit is that header count times `smallest page(schema)`, at most 8,388,608 B. That byte credit pays for one page per header.
7. Zakura sends a `Grant` in two cases: when every header of the round's header grant has arrived and rule 8 does not validate the round, and when a new round resumes a subscription after a prefix commit (rule 8). The `Grant` adds the new header grant of rule 3. Zakura never grants while header credit of the round is unspent. Unspent byte credit does not delay a `Grant`.
8. When the marker page arrives, Zakura sends `Close` for the subscription and then validates the round's staged headers. Once every header of the round's header grant has arrived, Zakura validates a prefix early when the budget is full, when the smaller of the durable room (rule 4) and the body window room (rule 5) is 0, or when the node validates bodies and the round extends the node's best header by at least 401 staged headers. After a prefix commits, the peer's next offer starts a new round. That round continues the same subscription with a `Grant` when all of these hold: the offer names the subscription's target; the subscription is not closing, has not reached its target, holds no unspent header credit and has every received page admitted; the new locator contains the admitted cursor; and, for a schema 1 subscription, §6.5 rule 1 still selects schema 1. A schema 0 subscription passes the last check. Otherwise the node closes the subscription.

### 6.5 Schema and outcomes

1. An ordinary round asks for schema 1 when both ends advertise it, no schema fallback holds for the peer, and the start height plus the round's header grant is at most the peer's work anchor height. The start height is the node's best header height for a new subscription, and the admitted cursor's height for a resumed one. Otherwise it asks for schema 0.
2. `HistoryPruned` after a schema 1 round starts a schema fallback for the peer: the next rounds ask for schema 0, starting at once. The fallback lasts 60 s and doubles with each repeat, up to 960 s.
3. `HistoryPruned` after a schema 0 round pauses ordinary rounds with the peer while the backoff holds and the node's best header does not change. The backoff starts at 60 s and doubles up to 960 s.
4. A round that the header chain admits clears the pause, and clears the fallback when the round used schema 1.
5. Every other outcome ends the round without a penalty. A peer that never answers a `Close` stalls (§5.6).

### 6.6 Request timer and progress

1. An `Open`, or a `Grant` that resumes a subscription in a new round (§6.4 rule 8), starts the round's 30 s request timer. A `Grant` within a round does not restart it.
2. Progress restarts the timer and clears the peer's strike count. Progress is a round that staged 250 headers since its last progress, or a round whose staged headers pass validation (§6.7). When a round's headers go to validation, the node restarts the timer and keeps the strike count.
3. Staging a page is not progress by itself. The node checks rule 2's count of 250 staged headers only when every header of the round's header grant has arrived and the round continues with a `Grant` (§6.4 rule 7). Reason: a peer could otherwise hold its round by sending one header per timer period.
4. A timer that expires while the node validates an ordinary round ends the round without charging the peer. A timer that expires while the node validates an aux repair restarts, and the repair continues; §6.9 rule 8 bounds it.
5. The node retries a `Close` that its full send queue refused every 1 s. The 30 s `Close` timer starts only after the transport wrote the `Close`.

### 6.7 Validation

1. The node validates staged headers under the Zcash consensus rules outside the reactor, then applies them to its header chain.
2. When the header chain attributes a failure to the peer's headers (an invalid header or a malformed delivery), the node closes the connection with `HSYNC_CLOSE_33` if the session that delivered the headers is still the peer's current session. The node parks the peer for `unproductive_peer_cooldown` in every case, even when the peer's session or round already ended.
3. A local failure never faults the peer. When the header chain refuses a round for local resources, the node starts no ordinary round until the header chain's state changes.
4. When a page that the subscriber accepted does not fit the node's own round state, the node ends the round and records the event. It does not close the connection, because the cause can be local.

### 6.8 BPv1 hold

A BPv1 peer sends `HeaderMeta`, which carries the header, for each block it admits (07).
So before it stages an ordinary offer from a peer with a live BPv1 session, the node asks the shared body claims (09) whether to wait for BPv1:

1. A live body claim on the target holds the offer.
2. A live grace hold on the target holds the offer when the target height lies in the BPv1 window ([09](09-node-integration-and-dual-stack.md)). Outside the window, the claims end the grace hold, and the offer is not held.
3. Otherwise, when the target height lies in the BPv1 window, a BPv1 session is live, the hash has no mark, the mark cap has room, and the target height lies above any mark watermark ([09](09-node-integration-and-dual-stack.md), section "Operations", rule 4), the node puts a grace hold on the hash and holds the offer.

A held offer stays unspent.
The node examines it again at each wakeup of the body claims ([09](09-node-integration-and-dual-stack.md), section "Wakeups") and when the earliest live entry expires.
Invariant 9 of [09](09-node-integration-and-dual-stack.md) bounds how many grace holds can delay one header.

### 6.9 Aux repair lane

1. **Trigger.** The header chain reports that the records of the selected header at height `h` are missing or disputed, with finalized height < `h` ≤ best header height. The node runs one repair at a time.
2. **Context.** The header chain returns the repair range of the selected chain and the header just below it, the predecessor.
3. **Supplier.** The node examines peers in a rotating order. A supplier must: advertise a best header at or above the first header of the range; advertise schema 1; fit at least one header of the range in both ends' page limits, or the whole range when the header chain cannot shorten it; hold no started round; serve no subscription; not have supplied the records that the node already holds for the range; not have supplied input that this repair excludes; not have been tried in this repair episode; and not wait for a new `Status` (rule 6). The node closes the live subscription of a supplier that passes the height, page-limit, schema and started-round checks, before it checks the other conditions.
4. **Request.** The node shortens the range to what the supplier can serve, when the header chain allows it. It opens a subscription with the range's last header as the target, the predecessor as the only locator, schema 1, and credit for the range. A repair's header grant has no 250-header bound: it may take the whole free header budget.
5. **Check.** One page must carry the whole range on the predecessor, end at the target, and carry a record for every header. A page that fails this sends the repair to the next supplier; the node records the event against the peer and keeps the connection. A page whose records the repair already excludes also sends the repair to the next supplier.
6. **Refusals.** After `TargetNotSelected`, the node asks that supplier again only after it sends a different `Status`. The third `TargetNotSelected` from one supplier in a repair episode counts as a tried supplier.
7. **Retries.** Local send and capacity failures retry after 1 s without charging the supplier. A repair round's request timer charges the supplier as an ordinary round does (§5.6). If the reactor shortened a repair's timer from an already-running deadline carried across a supplier transition, expiry softens to a normal strike rather than excluding the supplier for the entire repair episode.
8. **Deadline.** When the node's own validation or application of a repair runs for 30 min, the node stops.

### 6.10 Serving limits

1. **`Open` walks.** Each connection has a walk meter: 4 tokens, refilling 1 per 5 s. The first page read of an `Open` costs 1 token. A page read that finds the meter empty still starts, and its cost puts the meter 1 token in debt. While the meter is in debt, the publisher starts no page read for that connection. So 5 `Open` walks can start back to back.
2. **Near-tip refund.** The token comes back when that first page reaches the target with at most 16 headers, the target lies within 16 headers of the publisher's best header, and the schema is 0.
3. **Cache miss.** A later page read whose header-chain lookup walked more headers than the page carries costs 1 token.
4. **Reads.** At most 8 page reads run at once on the node, and at most 2 for one peer.
5. **Unsent pages.** One peer holds at most 64 MiB (67,108,864 B) of unsent pages and at least 4,000 queued output responses (`peer_output_responses >= 4,000`, matching one full subscription's credit of single-header pages). The node holds at most `node_serve_output_bytes`: by default serving sessions × 64 MiB, which is 6,528 MiB (102 × 64 MiB) at the default connection limits. A configured value below 64 MiB rises to 64 MiB.
6. **Path leases.** The header chain grants at most 16 path leases at a time, at most 1 per peer. 15 serve any range; 1 is kept for ranges of at most 4,000 headers. An unused lease expires after 30 s. The header chain keeps at most 16 continuation cursors, at most 2 per peer.
7. **Lost lease.** A page read that loses its lease tries once more, then waits.

### 6.11 Locators

Zakura builds its `Open` locators from its selected chain: the headers at 0, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512 and 1,000 below its best header, without those below its finalized header, then the finalized header.
The list holds at most 13 hashes, and its first entry is the best header.

## 7. Closes

### 7.1 Header-sync fault rows

| Row | Trigger | Check point |
|---|---|---|
| `HSYNC_CLOSE_3` | `Status` fails decode or a rule of §4.2 | Decode |
| `HSYNC_CLOSE_4` | `SubscribeHeaders` fails decode or a rule of §4.3 | Decode |
| `HSYNC_CLOSE_5` | `Headers` fails decode, including a bad header encoding, a body-size hint above 2,000,000 and a non-canonical record root | Decode |
| `HSYNC_CLOSE_6` | A record's height, or its pre-NU5 or pre-NU6.3 defaults, fail the checks of §4.1 | After decode |
| `HSYNC_CLOSE_7` | `HeadersOutcome` fails decode, including `subscription_id` 0 and code 4 | Decode |
| `HSYNC_CLOSE_10` | A page above the limits of the latest `Status` | After the payload is read and before decode (bytes); after decode (bytes and count) |
| `HSYNC_CLOSE_11` | A page or outcome with another target | After decode |
| `HSYNC_CLOSE_12` | A page with another schema | After decode |
| `HSYNC_CLOSE_13` | A first page whose parent is not the right locator | After decode |
| `HSYNC_CLOSE_14` | A later page whose parent is not the previous page's last header | After decode |
| `HSYNC_CLOSE_15` | A header that does not link to the header before it | After decode |
| `HSYNC_CLOSE_16` | A page that passes the target, or reaches the target height elsewhere | After decode |
| `HSYNC_CLOSE_17` | A page that passes through or ends at a locator other than the common ancestor | After decode |
| `HSYNC_CLOSE_18` | A page that ends at the target at the wrong height | After decode |
| `HSYNC_CLOSE_19` | A marker that disagrees with whether the page ends at the target | After decode |
| `HSYNC_CLOSE_20` | A marker after the subscription reached its target | After decode |
| `HSYNC_CLOSE_21` | An outcome code that is not legal (§4.5) | After decode |
| `HSYNC_CLOSE_31` | A `Grant` or `Close` that changes the target or schema | Publisher |
| `HSYNC_CLOSE_32` | An `Open` for a schema the publisher does not advertise | Publisher |
| `HSYNC_CLOSE_33` | Headers that fail validation, attributed to the peer | Validation (§6.7) |

The family has no rows 1, 2, 8, 9 or 22 to 30; 00 forbids reusing a missing number.
Every row names stream kind 5, version 9.

### 7.2 Regulation rows on stream 5

02 defines these rows.

| Row | Header-sync trigger |
|---|---|
| `REG_CLOSE_1` | A frame above 2,097,160 B or above its row's maximum |
| `REG_CLOSE_2` | A message type outside 1 to 4 |
| `REG_CLOSE_3` | Nonzero frame flags |
| `REG_CLOSE_4` | A payload below its row's minimum |
| `REG_CLOSE_6` | A page or outcome while no subscription is live |
| `REG_CLOSE_7` | A page that no live subscription's credit covers, or queued pages above the total unspent credit |
| `REG_CLOSE_10` | A page or outcome for another subscription; a `Grant` or `Close` for an unknown key |
| `REG_CLOSE_11` | A page above its subscription's unspent credit |
| `REG_CLOSE_12` | A `Grant` or `Close` out of sequence |
| `REG_CLOSE_13` | An acknowledgement of no sent page |
| `REG_CLOSE_15` | A `Grant` past the credit window |
| `REG_CLOSE_16` | A crossed `Grant` past the ended subscription's window |
| `REG_CLOSE_17` | An update after `Close` |
| `REG_CLOSE_18` | An `Open` that reuses a live or tombstoned key |
| `REG_CLOSE_19` | An `Open` while 2 subscriptions are live or closing |

The header-sync decode rules of §4.3 and §4.4 fire before the generic rules for an `Open` out of sequence, an update without credit, an `Open` above the credit window and a page without headers.
So `REG_CLOSE_14` never fires on stream 5, and `REG_CLOSE_12`, `REG_CLOSE_15` and `REG_CLOSE_11` never fire for those cases.

### 7.3 Neutral outcomes

| Outcome | Cause | Effect |
|---|---|---|
| Stall | §5.6 | First: session retired. Second on the connection: neutral close `StallPolicy`. The peer is parked for 60 s. |
| Session check failure | Wrong version, missing bit, outbound queue below 2 frames | Neutral close `IncompatibleConfiguration` |
| Admission refusal | The session limit of §6.2 rule 2 is full, the peer is parked, or the reactor's session-event queue is full | Session ended; connection kept |
| Local panic | The session's reader or publisher task panicked, or a header-chain call made for the peer panicked | Neutral close `LocalCancellation` |
| Legal outcome | Any code of §4.5 within its window | Round ends; §6.5 |
| Local refusal | Header chain refused for local resources; serving capacity busy | Ordinary rounds wait; publisher waits |

## 8. Constants and configuration

| Name | Value | Use |
|---|---|---|
| `ZAKURA_STREAM_HEADER_SYNC`, `ZAKURA_HEADER_SYNC_STREAM_VERSION` | 5, 9 | §3 |
| `ZAKURA_CAP_HEADER_SYNC` | `1 << 10` | §3 |
| Message types | 1 to 4 | §3 |
| `MAX_HS_MESSAGE_BYTES` | 2,097,152 B (2 MiB) | §3, §4.2 |
| Frame cap | 2,097,160 B | §3 |
| Header size | 1,487 B; Regtest 177 B | §4.1 |
| Body-size hint size, maximum | 4 B, 2,000,000 | §4.4 |
| `TREE_AUX_SCHEMA_V1_BYTES` | 156 B | §4.1 |
| Known schema mask | 1 | §4.2 |
| `HEADERS_RESPONSE_FIXED_BYTES` | 82 B | §4.4 |
| `Status`, `HeadersOutcome`, `SubscribeHeaders` payloads | 122 B, 41 B, 107..=523 B | §4 |
| `STATUS_CADENCE` | send 1 s, refill 500 ms, capacity 602 | §3 |
| `MAX_HS_RANGE` | 4,000 headers | §4, §6.4 |
| `DEFAULT_HS_RANGE` | 1,000 headers | §4.2 |
| `MAX_HS_PUSH_CREDIT_HEADERS`, `MAX_HS_PUSH_CREDIT_BYTES` | 4,000, 8,388,608 B | §4.3 |
| `MAX_HS_SUBSCRIPTIONS` | 1 | §4.2, §4.3 |
| `HS_SENT_CURSOR_RING` | 4,096 | §4.3 |
| `MAX_LOCATOR_HASHES` | 13 | §4.3, §6.11 |
| `INBOUND_QUEUE_DEPTH` | 4 frames | §3 |
| Write timeout | 10 s | §3 |
| Receive share | 11,557,919 B; Regtest 13,651,529 B | §3 |
| Output share | 10,485,321 B; Regtest 9,736,690 B | §3 |
| `MIN_PUBLICATION_INTERVAL`, `MAX_CHANGE_DELAY`, `PUBLICATION_RETRY_DELAY` | 1 s, 2 s, 100 ms | §5.4 |
| Request timeout | 30 s (not configurable) | §5.6, §6.6 |
| `CLOSE_RETRY_INTERVAL` | 1 s | §6.6 |
| `STATUS_EVENTS` | 2 back to back, refill 500 ms | §6.3 |
| `CACHED_PASS_BURST`, `CACHED_PASS_REFILL` | 32, 1 ms | §6.3 |
| `MAX_STAGED_TARGETS_V1` | 16 | §6.3, §6.4 |
| `HEADER_CHUNK_BUDGET_CAPACITY_V1` | 4,000 headers | §6.4 |
| `MAX_HEADER_CHUNK_RESERVATION_V1` | 250 headers | §6.4, §6.6 |
| `MAX_NON_FINALIZED_NODES_V1` | 65,536 headers | §6.4 |
| `INTEGRATED_HEADER_BODY_WINDOW_V1` | 4,000 headers | §6.4 |
| `HEADER_REFILL_BATCH_V1` | 401 headers | §6.4 |
| `PRUNED_BACKOFF_MIN`, `PRUNED_BACKOFF_MAX` | 60 s, 960 s | §6.5 |
| `MIN_PEER_IDENTITY_STATE` | 8 | §6.1 |
| `MAX_TARGET_REFUSALS_PER_SUPPLIER` | 3 | §6.9 |
| `VCT_REPAIR_RETRY_INTERVAL` | 1 s | §6.9 |
| `VCT_LOCAL_OPERATION_FATAL_AFTER` | 30 min | §6.9 |
| `OPEN_WALKS` | 4 tokens, refill 5 s | §6.10 |
| `NEAR_TIP_HEADERS` | 16 | §6.10 |
| `NODE_EXECUTION`, `PEER_EXECUTION` | 8, 2 | §6.10 |
| `SERVE_PEER_OUTPUT_BYTES` | 67,108,864 B (64 MiB) | §6.10 |
| `MAX_RETAINED_PATH_LEASES` | 16 (15 general, 1 bounded) | §6.10 |
| `MAX_PEER_CONTINUATIONS` | 2 | §6.10 |
| `RETAINED_PATH_LEASE_IDLE` | 30 s | §6.10 |
| `LEASE_ATTEMPTS` | 2 | §6.10 |
| Locator offsets | 0, 1, 2, 4, …, 512, 1,000 | §6.11 |

Configuration keys under `zakura.header_sync`:

| Key | Default | Rule |
|---|---|---|
| `max_headers_per_response` | 1,000 | Clamped to 1..=4,000 and advertised in `Status` |
| `status_refresh_interval` | 30 s | At least 1 s |
| `peer_limits.max_inbound_peers`, `peer_limits.max_outbound_peers` | 256, 256 | §6.2 |
| `max_unproductive_header_requests` | 1 | Expired request timers in a row that make one stall; 0 keeps every peer |
| `unproductive_peer_cooldown` | 60 s | Park after a stall or a validation fault; 0 disables it |
| `anchor_height`, `anchor_hash` | unset (genesis) | Both or neither. They must name genesis or a checkpoint of the network, at or below the verified tip at startup; otherwise the node refuses to start. |
| `node_serve_output_bytes` | serving sessions × 64 MiB | At least 64 MiB |

## 9. Invariants

1. The node never holds more than 4,000 headers across granted headers that have not arrived, staged headers and headers under validation.
2. At most 16 targets wait for a locator or are active, and each target has at most one peer.
3. A subscriber's credit window never exceeds 4,000 headers or 8,388,608 B.
4. A page that a conformant publisher sends never closes the connection at a conformant subscriber.
5. Every subscription ends with exactly one outcome, and the outcome's code is legal for it.
6. A node never faults a peer for a legal outcome, for a claim in a decodable `Status`, for a stall or for a local failure.
7. Each node-scope table keyed by peer identity holds at most `max(serving sessions, 8)` entries.
8. A reopened session gets no fresh `Status` send interval, `Status` event burst or `Open` walk tokens.
9. One peer never holds more than 64 MiB of unsent pages, and the node never holds more than `node_serve_output_bytes`.
10. A peer whose `Status` names the node's own best header is never charged a strike.

## Appendix A. Source map

Paths are under `crates/zakura-network/src/zakura/` unless noted.

| Section | Code |
|---|---|
| §3 Streams | `header_sync/v9/wire.rs` (`Message::LAYOUT`, `ROWS`, `BUDGET`, `layout_budget`, `update_bytes`, `serve_output_bytes`, `STATUS_CADENCE`, `SUBSCRIBE_HEADERS`), `header_sync/config.rs` (`header_sync_header_bytes_for_network`), `transport/message_rule/budget.rs` (`receive_bound`), `transport/service.rs` (`Stream::PERSISTENT`) |
| §4.1 Encodings | `header_sync/wire.rs` (`TreeAuxWire`, `validate_for`), `header_sync/v9/wire.rs` (`Cursor`, `entry_bytes`, `smallest_page`, `page_capacity`, `largest_page`), `crates/zakura-chain/src/block/serialize.rs` (`validate_header_version`), `crates/zakura-chain/src/work/difficulty.rs` (`Work`), `crates/zakura-header-chain/src/transition/types/auxiliary.rs` (`TreeAuxRecordV1`) |
| §4.2 `Status` | `header_sync/v9/wire.rs` (`StatusPayload`, `check_status`), `header_sync/v9.rs` (`Status::from_snapshot`), `header_sync/reactor.rs` (`build_header_sync_reactor`, `PageLimits`) |
| §4.3 `SubscribeHeaders` | `header_sync/v9/wire.rs` (`UpdatePayload`, `check_update`), `header_sync/v9/publisher.rs` (`Publisher::apply`, `PublisherFault`), `header_sync/v9/publisher/state.rs` (`open`, `update`), `regulation/subscription/publisher.rs` (`PublicationLedger`, `PublicationSlots`) |
| §4.4 `Headers` | `header_sync/v9/wire.rs` (`PageFixed`, `decode_page`), `header_sync/peer.rs` (`admit`, `check_records`, `decode_row`), `header_sync/v9/subscriber.rs` (`Subscriber::admit`, `SubscriberFault`), `header_sync/v9/subscriber/state.rs` (`check_caps`, `receive_page`), `regulation/subscription/subscriber.rs` (`check_header`, `frame_rejection`), `transport/message_rule/frame_filter.rs` |
| §4.5 `HeadersOutcome` | `header_sync/v9/wire.rs` (`HeadersOutcomeCode`), `header_sync/v9/publisher/state.rs` (`is_legal`, `in_window`, `end_due`), `header_sync/v9/subscriber/state.rs` (`receive_outcome`) |
| §5.1 Session start | `header_sync/service.rs` (`HeaderSyncService::session_policy`, `add_peer`) |
| §5.3 Publisher | `header_sync/v9/publisher.rs` (`publish`, `start_page`, `run_job`, `lease_and_read`, `check_following`, `page_output`), `header_sync/v9/publisher/state.rs` (`next_job`, `commit`, `finish`, `on_probe`, `on_lease_refused`, `on_lease_acquired`, `on_empty_page`, `page_room`), `crates/zakura-node-services/src/header_chain.rs` (`Port`), `crates/zakura-state/src/service/finalized_state/header_chain.rs` (`acquire_retained_path`) |
| §5.4 `Status` schedule | `header_sync/scheduler/status.rs` (`StatusPublisher`), `header_sync/service.rs` (`PeerSession::try_send_status`, `HeaderConnectionState`), `header_sync/reactor.rs` (`send_status`, `refresh_statuses`) |
| §5.6 Stalls | `header_sync/reactor.rs` (`retire_timed_out_requests`, `charge_unproductive_request`, `stall_session`, `retire_unanswered_closes`), `header_sync/service.rs` (`PeerSession::note_stall`), `regulation/stall.rs` |
| §6.1–6.3 | `header_sync/reactor/state.rs` (`ReactorState`, `CachedPassBudget`), `header_sync/peer/state.rs` (`STATUS_EVENTS`), `header_sync/reactor.rs` (`handle_peer_connected`, `handle_status`, `consider_advertised_header_target`, `schedule_cached_statuses`), `header_sync/scheduler/peer_work/policy.rs` (`decide_offer`, `PeerWorkPriority`), `header_sync/service.rs` (`session_demand`, `wants_peer`) |
| §6.4 Budget | `header_sync/scheduler/peer_work.rs` (`PeerWorkQueue`), `header_sync/scheduler/peer_work/policy.rs` (`fair_request_count`, `page_next`), `header_sync/reactor.rs` (`ordinary_headroom`, `negotiated_response_limits`, `request_header_prefix_remaining`, `handle_header_locator_ready`, `continue_round`), `header_sync/v9/subscriber/state.rs` (`window`, `grant_due`, `resumable`) |
| §6.5 Schema | `header_sync/reactor/state.rs` (`ordinary_schema`, `note_history_pruned`, `PrunedBackoff`) |
| §6.7 Validation | `header_sync/reactor.rs` (`handle_typed_failure`, `dispatch_misbehavior`, `report_misbehavior`), `crates/zakurad/src/commands/start/zakura/header_sync_driver.rs` |
| §6.8 BPv1 hold | `header_sync/reactor.rs` (`holds_for_bpv1`), `crates/zakura-node-services/src/body_claims.rs` (`defer_to_bpv1`, `is_bpv1_peer`, `next_live_expiry`) |
| §6.9 Repair | `header_sync/reactor/repair.rs`, `header_sync/reactor/state.rs` (`repair_candidates`), `header_sync/scheduler/repair.rs`, `header_sync/scheduler/peer_work/policy.rs` (`repair_page`) |
| §6.10 Serving | `header_sync/v9.rs` (`serving_limits`, `serving_capacity`, `SERVE_PEER_OUTPUT_BYTES`), `header_sync/v9/publisher/state.rs` (`OPEN_WALKS`, `NEAR_TIP_HEADERS`), `regulation/sizing.rs`, `crates/zakura-state/src/service/finalized_state/header_chain.rs` (lease limits) |
| §6.11 Locators | `crates/zakura-header-chain/src/discovery/mod.rs` (`HeaderLocator::for_selected_path`) |
| §7 Closes | `transport/close.rs` (`HSYNC_CLOSE_*`, `REG_CLOSE_*`), `header_sync/v9/subscriber.rs`, `header_sync/v9/publisher.rs`, `regulation/subscription.rs` (`SubscriptionFault`) |
| §8 Configuration | `header_sync/config.rs` (`ZakuraHeaderSyncConfig`), `header_sync/events.rs` (`HeaderSyncStartup`) |

## Appendix B. Implementation notes

1. **Unchecked `Open` height.** The publisher does not check the height in an `Open`'s acknowledgement. This spec requires the subscriber to send the height of locator 0.
2. **Caps from an older `Status`.** The subscriber takes a new subscription's page limits from the `Status` that its scheduler chose, which can be older than the latest `Status` on the session. A later `Status` replaces them. Sender rule 2 of §4.2 makes the difference harmless; Zakura's limits never change.
3. **Unreachable rows.** `REG_CLOSE_14` cannot fire on stream 5, and the subscriber's empty-page check cannot fire, because decoding rejects those cases first (§7.2). `HSYNC_CLOSE_32` cannot fire against Zakura, which always advertises schema 1.
4. **Advisory retention height.** No receiver uses `oldest_retained_height` beyond the decode check.
5. **Output budget above the share.** Serving reserves 64 MiB of unsent pages per peer, more than six times the output share of 10,485,321 B.
6. **Stale default in code.** The code comment on `node_serve_output_bytes` gives 92 × 64 MiB = 5.75 GiB. The node passes its total connection count, which includes the 10 funded places (02), so the default is 102 × 64 MiB = 6,528 MiB.
7. **Ironwood activation.** A code comment on the record type says the Ironwood count is zero before NU7. The wire check and the record builder use NU6.3. This spec requires NU6.3.
8. **Inert settings.** `peer_limits.inbound_queue_depth`, `peer_limits.outbound_queue_depth` and `peer_limits.max_pending_escalations` are accepted and ignored.
9. **Unused event.** The reactor ignores `Event::AdvisorySummary`, and nothing sends it.
10. **Repair page limits.** An aux repair `Open` takes its page limits from a copy of the supplier's `Status` with `max_headers_per_response` set to the repair count. The credit bounds the pages to the same count, so a conformant supplier is never closed for it.

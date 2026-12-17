# 08 — Miner Mesh: design overview

Miner Mesh keeps block-producing nodes directly connected to the gateways of recent miners so newly found blocks cross between miners in one hop.
A mining node declares its gateway in a non-consensus coinbase `OP_RETURN` output; mining nodes and relays rank gateways by recent best-chain block counts and reserve a small pool of connection places above the ordinary peer limit for top gateways.
Normative rules and the `getminermeshinfo` schema are in [specs/08](../../specs/p2p/08-overlay-miner-mesh.md).

## Goals and constraints

- Connect active miners directly to the gateways producing most recent blocks, without trusted lists, registration, or new P2P messages.
- Protect ordinary connectivity: preferred gateways occupy slots _above_ `max_connections` and never evict ordinary peers.
- Bound memory and connection overhead even if coinbases advertise thousands of distinct gateway IDs.
- Keep coinbase outputs completely outside consensus rules so non-participating nodes follow the exact same chain.

## How it works

```mermaid
flowchart LR
  T[Block template RPC] -->|adds 34 B output| C[Coinbase]
  C -->|mined block| S[Best chain]
  S -->|10+ deep, last 2 days| R[Tracker: counts per gateway ID]
  R -->|>= 10 blocks while synced| K[Ranking + <=4 template nodes]
  K --> M[Resolve 20 B prefix against connections, dials, book]
  M --> H[Hold & preferred set <= 10]
  H --> D[Preferred dial pass]
  H --> A[Inbound / outbound slot checks]
```

1. A mining node with `mining.miner_mesh = true` appends a zero-value 34-byte `OP_RETURN "MR" 01 || gateway_id` output (first 20 bytes of its own or its relay's `NodeId`) to every coinbase template.
2. Any node that mines or enables `mining.miner_mesh` runs a coinbase-only tracker over best-chain heights from `10` blocks below tip back `< 2 days` (`6,912` blocks at 25 s spacing), counting blocks per gateway ID.
3. Gateways with `>= 10` blocks enter the ranking (most blocks first) while the node is synced; any own gateway (`mining.miner_mesh = true` with no external gateway) may also configure up to `4` **template nodes** (its own pool's mining nodes) ranked ahead of block-ranked gateways.
4. On each 1 s candidate-dialer cycle, the node resolves each gateway ID against known nodes (registered peers, active dials, discovery book, and key moves) and assigns up to `10` budget-funded preferred places above `max_connections`.
5. The preferred dial pass dials preferred-set members ahead of ordinary candidates; inbound callers take their preferred place once TLS proves their `NodeId`.

Nodes that neither mine nor set `mining.miner_mesh` run none of this and hold zero preferred places.

## Main signals

Miner Mesh introduces no P2P message, stream kind, capability bit, or service ID:

| Signal | Carrier | Read by | Effect |
|---|---|---|---|
| Gateway output | 34 B zero-value coinbase `OP_RETURN` (`"MR" 01` + 20 B ID) | Nodes preferring gateways, once block is `10` deep | Adds one block to that gateway ID's window count |
| TLS `NodeId` & earlier `NodeId` proof | v2 handshake ([01](01-quic-transport-and-identity.md)) | Slot admission & move tracking | Binds connection to its gateway ID across key additions |
| Admission refusal | QUIC close code `1` (`resource`, [02](02-handshake-sessions-and-regulation.md)) | Refused peer | Neutral refusal; no peer fault |

## Notable design choices

### Proof-of-work ranking without new wire state

Ranking solely by recent best-chain coinbases ties membership directly to hashpower: raising rank requires mining blocks, `>= 10` blocks filters rare noise, starting `10` blocks deep ignores shallow reorgs (deeper reorgs repair counts), and withholding block-ranked gateways while unsynced prevents dialing stale miners during IBD.

### Additive slots with no protocol privilege

Preferred places sit on top of `max_connections` (funded by the `16 GiB` peer memory budget), so gateways never displace ordinary peers, and reclassification on ranking changes closes no existing connection.
Because TLS reveals a caller's `NodeId` only at handshake completion, an unfilled held place admits unknown inbound callers to TLS before checking membership.
Once connected, gateways exchange the same block messages as other peers and get no exemption from part checks or block validation.

### 20-byte prefix collision defense and key-rotation continuity

A 20-byte prefix resists targeted preimage attacks (`~2^160`), while any two-way collision (`~2^80`) is neutralized by checking all known nodes: an ambiguous gateway ID is neither preferred nor dialed, and one node never occupies two preferred places.
When a gateway adds a key and changes `NodeId`, its TLS earlier-`NodeId` proof and outbound move table keep its preferred place while recent blocks still carry the old prefix.

### Mutual-dial grace prevents self-blocking

Because an outbound dial reserves its slot immediately, two gateways preferring each other could fill each other's slot if they dialed simultaneously.
The node with the higher `NodeId` therefore waits `5 s` before dialing a lower-`NodeId` member ([03](03-reactor-discovery.md)).

## Limits and failure handling

- **Bounds:** Ranking caps at `256` entries (`<= 10` funded preferred places); tracker reads only coinbases (`10 s` read timeout, `5 s` retry); pruned nodes publish partial counts.
- **Unreachable entries:** Unmatched block-ranked gateways get no place and backed-off members yield to standby gateways; non-ambiguous template nodes keep their places even while unreachable (warning at startup if they crowd out block-ranked gateways).
- **Observability:** `getminermeshinfo` always returns a structured JSON snapshot (even without a v2 endpoint or tracker).

## Related documents

- [specs/08](../../specs/p2p/08-overlay-miner-mesh.md): coinbase layout, window math, resolution/slot rules, and RPC schema.
- [01 QUIC transport and identity](01-quic-transport-and-identity.md): `NodeId`s, earlier `NodeId`s, and pinned key files.
- [02 Handshake, sessions and regulation](02-handshake-sessions-and-regulation.md): peer memory budget and admission slots.
- [03 Discovery](03-reactor-discovery.md) and [07 BPv1](07-reactor-bpv1.md): preferred dial pass and zero BPv1 privilege.

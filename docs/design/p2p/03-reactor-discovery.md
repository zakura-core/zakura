# 03 — Discovery: design overview

Discovery spreads self-authenticating peer records and drives outbound dialing so a node starting from a few seeds quickly builds a healthy peer set.
Its core challenge is resisting free-identity adversaries: attackers must neither poison the routing view, amplify traffic toward victims, nor scrape the node's peer table.
Normative rules and test vectors are in [specs/03](../../specs/p2p/03-reactor-discovery.md).

## Goals and constraints

- Bootstrap from configured seeds to a full outbound peer set within seconds, then release seed slots.
- Make every relayed record independently verifiable under hybrid post-quantum signatures without contacting its author.
- Disclose only addresses backed by local connection evidence, and throttle disclosure per requester to resist book scraping.
- Tear down discovery-only connections rapidly so seeds and relays do not fill with idle crawlers.
- Bound book memory, signature-verification CPU, and query bandwidth per peer and node-wide.

## How it works

Discovery runs on persistent stream kind `4` (opened by the connection initiator).
Both sides immediately run symmetric discovery rounds without waiting for each other: sending their signed self-record (`Hello`), querying peer records (`GetPeers`/`Peers`), and querying ephemeral service summaries (`GetServices`/`Services`).
Verified records enter the node-wide **book** (up to `10,000` entries).

```mermaid
sequenceDiagram
    participant I as Initiator
    participant R as Responder
    I->>R: Hello(self-record), GetPeers, GetServices
    R->>I: Hello(self-record), GetPeers, GetServices
    R->>I: Peers, Services
    I->>R: Peers, Services
    alt Shared with another service
        I->>R: Repeat round every 15 s
    else Discovery is sole owner
        I--xR: Close once answers settle (at most 8 s from round start)
    end
```

Two dialers consume the book:

- The **bootstrap dialer** holds up to `2` seed connections until enough distinct non-seed outbound hosts stay registered for `60 s`, then closes its seed links (seeds keep a full mesh with each other).
- The **candidate dialer** runs every `1 s` (up to `4` concurrent dials, targeting `1/4` of `max_connections`, `23` at defaults): first dialing Miner Mesh ranked gateways ([08](08-overlay-miner-mesh.md)), then ordinary book candidates.

## Main messages

| Message | Stream | Direction | Purpose |
|---|---|---|---|
| `Hello` | 4 | Both | Author's own dual-signed node record |
| `GetPeers` | 4 | Both | Requests up to `32` records with optional service filter and sorted exclusion list |
| `Peers` | 4 | Answer | Relayed signed records from the responder's disclosure window |
| `GetServices` | 4 | Both | Requests live service summaries |
| `Services` | 4 | Answer | Short-lived (`30 s`) unsigned per-service status summaries |

## Notable design choices

### Self-verifying dual-signed records

Because a key list stores only the 32-byte fingerprint of a node's ML-DSA-65 key, each record carries the full ML-DSA-65 key and signature in its trailing extension TLVs.
ML-DSA-65 signs the record up to the key TLV, and Ed25519 signs the whole body including the ML-DSA-65 signature, preventing signature stripping or substitution.
Each record grows to ~`5.6 KB` (`9,601 B` max), and `Peers` answers cap at `67,562 B` (~12 typical records).

### Confirmation before disclosure and tiered eviction

Any node can sign a record claiming someone else's IP.
A node therefore serves a record in `Peers` only after observing local evidence for one of its addresses (the author connected from that IP, or a local dial succeeded).
Because per-relay fair eviction breaks down when an attacker controls many identities, eviction drops expired, failing, and unconfirmed entries before confirmed ones, while a `256`-entry per-relay cap limits any single relayer's footprint.
A record gives the dialer a destination; only an authenticated connection proves that the node at that address controls the advertised identity.

### Keyed 10-minute disclosure windows

Once per 10-minute epoch, the responder shuffles its eligible records into a snapshot.
A keyed BLAKE2b hash of `(requester NodeId, epoch)` picks a contiguous 32-entry window, and filters (`wanted`, `exclude`) run _inside_ that window so skipped slots still count.
Scraping the book requires many epochs or many connected identities.

### Atomic sole-owner teardown

Discovery closes a connection after `8 s` (counted from round start) only if no other service holds an admitted session on it, checking ownership as the final step before closing so late-starting services keep the link.
A `60 s` cooldown prevents immediately redialing peers torn down this way.

### `(NodeId, IP)` anti-framing dial backoff

Failed dials back off per `(NodeId, IP)` pair (`60 s` doubling to `1 h`, capped at `32,768` entries) rather than per IP alone, so throwaway identities listing a victim's IP cannot suppress dials to the real node.

## Limits and failure handling

- **Bounds:** `10,000` book entries (`256`/relay); `1` live query of each kind per session; `4` concurrent answer productions node-wide (`1`/peer); off-lock signature verification capped at `max(1, CPUs / 4)` tasks, skipping unchanged stored records.
- **Faults vs. drops:** Bad signatures, wrong network/chain, and malformed frames close with `DISCO_CLOSE_*` / `REG_CLOSE_*`. Expired records, unsupported keys, and non-dialable addresses drop without penalty.
- **Pacing & persistence:** Exhausted cadence buckets pause reads rather than closing. Two failed discovery sessions on one connection retire discovery there while other services continue. Up to `256` book entries and the monotonic sequence number persist across restarts.

## Related documents

- [specs/03](../../specs/p2p/03-reactor-discovery.md): wire layouts, record rules, address scope, sampling vector, and close rows.
- [01 QUIC transport and identity](01-quic-transport-and-identity.md): key lists, `NodeId`, and ML-DSA-65 record signatures.
- [02 Handshake, sessions and regulation](02-handshake-sessions-and-regulation.md): cadence, reservations, and admission limits.
- [08 Miner Mesh](08-overlay-miner-mesh.md): gateway ranking behind preferred dials.
- [specs/10](../../specs/p2p/10-appendix-reserved-and-unmerged.md): planned inbound reachability probing.

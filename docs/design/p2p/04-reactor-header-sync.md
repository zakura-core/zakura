# 04 — Header sync: design overview

Header sync keeps a node's header chain aligned with its peers' most-work chains so block sync can fetch bodies in parallel.
Peers advertise their chain head in `Status`, and subscribers pull headers via credit-bounded push subscriptions (`SubscribeHeaders` → `Headers` → `HeadersOutcome`).
The design bounds pre-allocation memory and CPU work while keeping header staging tightly coupled to verified block-body progress.
Normative rules are in [specs/04](../../specs/p2p/04-reactor-header-sync.md).

## Goals and constraints

- Sync any peer's better chain—including forks—from the highest common ancestor in minimal round trips.
- Bound per-peer buffered bytes and verification work before reading payloads.
- Keep headers within ~`4,000` heights of verified bodies so unverified-body headers do not pile up.
- Carry optional note-commitment tree auxiliary records for checkpoint sync, with automatic fallback and repair when a peer lacks or disputes them.
- Never fault a peer for legal reorgs, pruning, or slow links.

## How it works

The connection initiator opens persistent stream kind `5`; both ends run symmetric publisher and subscriber roles.

```mermaid
sequenceDiagram
    participant S as Subscriber
    participant P as Publisher
    P->>S: Status (best header, finalized anchor, suffix work, page limits)
    S->>P: SubscribeHeaders Open (target, <=13 locators, header + byte credit)
    P->>S: Headers page (parent = highest common locator, hints, optional aux)
    S->>P: SubscribeHeaders Grant (more credit)
    P->>S: Headers page ... final page marks target reached
    S->>P: SubscribeHeaders Close
    P->>S: HeadersOutcome (SubscriptionClosed)
```

Each end sends `Status` on session start, within `2 s` of a chain change, and every `30 s` otherwise.
When a peer advertises an unknown target, the subscriber sends `Open` with an exponentially spaced locator (up to `13` hashes back to its finalized anchor) and initial credit.
The publisher walks from the highest common locator on its path to the target, streaming `Headers` pages within unspent credit until it marks the target reached (or terminates early with `HeadersOutcome`), after which the subscriber validates and commits the staged batch.

## Main messages

| Message | Stream | Direction | Purpose |
|---|---|---|---|
| `Status` | 5 | Both | Advertises best header, finalized anchor, suffix work, retained floor, and page limits |
| `SubscribeHeaders` | 5 | Subscriber → publisher | `Open`, `Grant` credit, or `Close` one subscription |
| `Headers` | 5 | Publisher → subscriber | Linked header page with 4-byte body-size hints and optional 156-byte tree aux records |
| `HeadersOutcome` | 5 | Publisher → subscriber | Terminal reason (`TargetNotRetained`, `NoLocatorIntersection`, `HistoryPruned`, `TargetNotSelected`, `SubscriptionSuperseded`, `SubscriptionClosed`) |

## Notable design choices

### Pull-authorized push with dual-dimension credit

Request-per-page sync stalls for one RTT on every page.
Credit subscriptions let the publisher pipeline pages while the subscriber retains full control.
Each header costs work to check and encoded sizes vary (`177 B` Regtest vs. `1,487 B` Mainnet, plus optional aux records), so a header count bounds verification work while a byte limit bounds data in transit.
The transport checks every page's length against unspent credit on the 8-byte header before allocating payload memory, fixing per-connection buffering to one credit window plus one page (~`10 MiB`).

### Fork-aware locators and pre-PoW linkage checks

Because the publisher must start from the _highest_ locator on its path to the target, a subscriber rejects any page that passes through a higher locator or fails parent chaining before running Equihash or difficulty validation.

### Two-tier target fairness and body-coupled staging

A node stages at most `4,000` headers across all peers (`250` per ordinary grant, `16` concurrent targets) and stops staging ~`4,000` headers ahead of the verified tip.
Scheduling does not reward higher unauthenticated `Status` work claims, preventing a peer from starving others by advertising fake work.
When a BPv1 session is live and a near-tip offer falls in the BPv1 window, header sync places one short grace hold so BPv1 can deliver the block first ([09](09-node-integration-and-dual-stack.md)).

### Auxiliary tree records and dedicated repair lane

Schema `1` attaches a 156-byte record per header (Sapling/Orchard/Ironwood roots, tx counts, auth data root) so checkpoint sync can build commitment trees ahead of bodies; chain state authenticates Heartwood+ fields against subsequent ZIP 221 header commitments.
If a peer replies `HistoryPruned` on schema `1`, the node retries immediately on schema `0` while backing off schema `1` for `60 s` to `960 s` (whereas schema-`0` `HistoryPruned` pauses ordinary rounds for that peer).
Missing or disputed records trigger a single-slot repair lane that requests the exact range with schema `1` across untried peers, stopping the node if repair validation runs past `30 min`.

### Local send priority `10` and ancestry-walk metering

Header streams outrank bulk block sync and transaction relay (`0`) because headers unblock block fetches, while yielding to near-tip BPv1 (`30`/`20`).
On the serving side, a connection-scoped walk meter (`4` tokens refilling every `5 s`, refunding short near-tip schema-`0` opens) limits expensive deep-locator walks without harming tip following.

## Limits and failure handling

- **Faults:** Malformed messages, credit overruns, broken parent/locator linkage, and peer-attributed consensus validation failures close with `HSYNC_CLOSE_*` / `REG_CLOSE_*` (and a `60 s` peer cooldown on validation faults).
- **Stalls:** A peer that fails to stage `250` headers (or complete its grant) within `30 s`, or fails to answer `Close` within `30 s`, stalls. First stall retires the session and parks the peer for `60 s`; second stall on the same connection closes neutrally.
- **Serving & flood caps:** `8` concurrent page reads node-wide (`2`/peer), `64 MiB` unsent per peer (`6,528 MiB` default node-wide), `16` path leases; inbound `Status` coalesces to the latest offer.

## Related documents

- [specs/04](../../specs/p2p/04-reactor-header-sync.md): exact layouts, credit math, publisher/subscriber state machines, and close rows.
- [02 Handshake, sessions and regulation](02-handshake-sessions-and-regulation.md): generic subscription rules and stalls.
- [05 Block sync](05-reactor-block-sync.md): body fetching driven by admitted headers.
- [07 BPv1](07-reactor-bpv1.md) and [09 Node integration](09-node-integration-and-dual-stack.md): grace holds, body claims, and header-chain readiness.

# Zakura v2 P2P Stack — Specifications and Design Index

> **Baseline:** `origin/main` commit `f4df2a7e435707c13b43f985f0e717d6cd55cb50` (`v1.10.1`, 2026-12-14).
> **Scope:** Normative specifications `00`–`09` describe shipped `origin/main` (`f4df2a7e43`). Unmerged drafts, reserved allocations, and planned protocol changes live in [`10-appendix-reserved-and-unmerged.md`](10-appendix-reserved-and-unmerged.md) and linked proposal specs.

---

## How This Documentation Set Is Organized

Each shipped P2P v2 component (`00`–`09`) has two paired documents:

- **Specification (`docs/specs/p2p/XX-*.md`):** Normative, clean-room protocol definition (RFC 2119 / RFC 8174) covering wire formats, exact bounds, cryptographic pre-images, validation order, state lifetimes, local policy, close rows, constants, invariants, source map, and implementation notes.
- **Design Overview (`docs/design/p2p/XX-*.md`):** Concise (~1-page) architectural guide written for an experienced P2P engineer: goals, constraints, main messages and exchange flow, standout design choices, and failure handling. Non-normative; when a design overview and a specification disagree, the specification wins.

Chapter `10` has no design overview because it is a non-normative ledger of planned and unmerged work rather than a shipped component.

---

## Stack Index

| # | Component | Scope Summary | Spec | Design |
|---|---|---|---|---|
| **00** | **Architecture & Registry** | Stack-wide glossary, operating modes (`legacy`/`zakura`/`dual`), ALPN, capability bits, stream kinds, local send priorities, service IDs, legacy service bits, 26-message index, state-scope rules, close-row families | [Spec](00-architecture-and-registry.md) | [Design](../../design/p2p/00-architecture-and-registry.md) |
| **01** | **QUIC Transport & PQ Identity** | QUIC v1 profile, `X25519MLKEM1024` + Ed25519/ML-DSA-65 (`0xfe65`) TLS 1.3 RPK handshake, key lists, earlier `NodeId` prefix proofs, pre-TLS admission hook, padded 1-RTT hello, idle-adjusted CUBIC, priority scheduling | [Spec](01-quic-transport-and-identity.md) | [Design](../../design/p2p/01-quic-transport-and-identity.md) |
| **02** | **Handshake, Sessions & Regulation** | Wire primitives, stream preludes, 8-byte frames, Stream `0` control handshake, `p2pv2up` TCP upgrade prelude, session assembly and collisions, declarative message roles (cadence, byte rate, requests, subscriptions), peer memory budget (`16 GiB`), `CONN_CLOSE_*` & `REG_CLOSE_*` | [Spec](02-handshake-sessions-and-regulation.md) | [Design](../../design/p2p/02-handshake-sessions-and-regulation.md) |
| **03** | **Discovery** | Dual-signed node records (`Hello`, `GetPeers`/`Peers`, `GetServices`/`Services`), address confirmation before disclosure, 10-minute keyed disclosure windows, sole-owner teardown, bootstrap seed release, `(NodeId, IP)` backoff | [Spec](03-reactor-discovery.md) | [Design](../../design/p2p/03-reactor-discovery.md) |
| **04** | **Header Sync** | Pull-authorized push header subscriptions (`Status`, `SubscribeHeaders`, `Headers`, `HeadersOutcome`), fork-aware locators, dual header+byte credit, tree aux records and repair lane, BPv1 grace holds, priority `10` | [Spec](04-reactor-header-sync.md) | [Design](../../design/p2p/04-reactor-header-sync.md) |
| **05** | **Block Sync** | Parallel single-block downloads (`Status`, `GetBlocks`, `Block`, `BlocksDone`, `RangeUnavailable`), byte-based BBR-like request window + reliability score, floor rescue, header-first two-stage decode, look-ahead & commit-window bounds, BPv1 body claims | [Spec](05-reactor-block-sync.md) | [Design](../../design/p2p/05-reactor-block-sync.md) |
| **06** | **Transaction Relay** | Dual-stream mempool relay (data stream `Have`/`Tx`, state stream `Hello`/`GetTxs`/`NotFound`), connection-scoped `Have` byte rate, exclusive node-wide fetch claims, admission thresholds + first-source protection, staggered fan-out, AIMD window, tip-gated cooldowns | [Spec](06-reactor-tx-relay.md) | [Design](../../design/p2p/06-reactor-tx-relay.md) |
| **07** | **Block Propagation v1 (`bpv1`)** | Near-tip GF(2^16) erasure-coded block relay (`HeaderMeta`, `Have`, `Part`, `Want`, `WantEnd`, `StripeDone`, `BlockDone`), coinbase PoW commitment, two-hop holder push + arrival-ordered pull, zero-copy prefix authorization, monotonic repair and block-sync fallback, priorities `30`/`20` | [Spec](07-reactor-bpv1.md) | [Design](../../design/p2p/07-reactor-bpv1.md) |
| **08** | **Miner Mesh Overlay** | Non-consensus coinbase `"MR"` `0x01` 20-byte gateway ID outputs, recent-miner ranking (`[newest - 2 days, tip - 10]`, `>= 10` blocks), up to `10` funded preferred places above `max_connections`, ambiguity refusal, key-move tracking, `getminermeshinfo` RPC | [Spec](08-overlay-miner-mesh.md) | [Design](../../design/p2p/08-overlay-miner-mesh.md) |
| **09** | **Node Integration & Dual Stack** | Single-owner block-application phases (`legacy bootstrap`, `native`, `fallback draining`, `legacy fallback`, `failed`), shared body claims and grace holds, bundled genesis, core vs. classic pool wiring, `p2pv2up` handoff deadline (`200 ms` margin) and fallback watchdog | [Spec](09-node-integration-and-dual-stack.md) | [Design](../../design/p2p/09-node-integration-and-dual-stack.md) |
| **10** | **Planned & Unmerged Work** _(Non-Normative)_ | Live identifier collision matrix (including the bit `1 << 14` conflict between `#2754` and `#2805`) and protocol-level summaries of unmerged drafts and open plans | [Ledger](10-appendix-reserved-and-unmerged.md) | — |

---

## Quick-Reference Protocol Registry (`f4df2a7e43`)

Transport ALPN: **`p2p-v2/5`** (protocol version `5`, control handshake version `1`, legacy `NODE_P2P_V2` service bit `24`). Default peer memory budget: **`16 GiB`** (`17,179,869,184 B`) → **`108`** funded connections on Mainnet/Testnet (`135,880,407 B`/conn; Regtest `137,974,017 B`/conn → `107`), covering `92` ordinary slots plus `10` funded preferred places.

| Cap Bit | Status | Stream Kind(s) | Ver | Open Mode / Reopen | Local Prio | Frame Cap | Receive / Output Share per Conn | Discovery Service ID | Enabled on `zakura`/`dual` |
|---|---|---|---:|---|---:|---:|---|---|---|
| _(none)_ | Shipped | `0` (`control`) | `1` | Initiator / once | `0` | `16 KiB` (`4 B` len) | `32 MiB` / `32 MiB` (initial windows) | — | Always |
| _(none)_ | Unassigned | `1` _(metrics label only)_ | — | — | — | — | — | — | Unused |
| `1 << 0..=5` | **Retired** | _(2, 3 & old stream versions)_ | — | — | — | — | — | — | Retired |
| `1 << 6` | **Reserved** | `8` _(unmerged)_ | — | — | — | — | — | `zakura.spentness.v1` _(unmerged)_ | Unmerged |
| `1 << 7` | **Reserved** | `7` _(spec-only)_ | — | — | — | — | — | — | Spec-only |
| `1 << 8` | **Shipped** | `6` (`block_sync`) | `3` | **Either side** / reopen | `0` | `3,145,736 B` | `43,318,458 B` / `35,554,458 B` | `zakura.block_sync.v1` | Always |
| `1 << 9` | **Shipped** | `4` (`discovery`) | `2` | Initiator only / reopen | `0` | `307,242 B` | `722,430 B` / `619,288 B` | `zakura.discovery.v1` | Always |
| `1 << 10` | **Shipped** | `5` (`header_sync`) | `9` | Initiator only / reopen | **`10`** | `2,097,160 B` | Common: `11,557,919 B` / `10,485,321 B`<br>Regtest: `13,651,529 B` / `9,736,690 B` | `zakura.header_sync.v2` | Once header chain is ready |
| `1 << 11` | **Shipped** | `9` (`tx_relay_data`)<br>`10` (`tx_relay_state`) | `1` | Initiator only / reopen | `0`<br>`0` | `2,004,096 B`<br>`4,096 B` | `4,194,304 B` / `4,194,304 B`<br>`65,536 B` / `65,536 B` | `tx-relay` | Default on (with core pool) |
| `1 << 12` | **Retired** | _(BPv1 v1)_ | — | — | — | — | — | — | Retired |
| `1 << 13` | **Shipped** | `11` (`bpv1_control`)<br>`12` (`bpv1_data`) | `2` | **Either side** / reopen | **`30`**<br>**`20`** | `59 B`<br>`2,006,286 B` | `524,288 B` / `524,288 B`<br>`8,388,608 B` / `8,388,608 B` | `bpv1` | Default on (starts with stack) |
| `>= 1 << 14` | **Free** | `>= 13` _(except test kinds)_ | — | — | — | — | — | _(Coordinate `#2754` & `#2805` on bit 14)_ | Unassigned |

_Note:_ Discovery also advertises `zakura.service_discovery.v1` (service summary discovery) and decodes retired `zakura.header_sync.v1` (summary tag `1`) for compatibility only. See [`00-architecture-and-registry.md`](00-architecture-and-registry.md) for the complete capability, stream-kind, test-allocation, and 26-message registries.

---

## Crate Contract, Proposals, and Supporting Documentation

- **Rust crate contract (`zakura-quic`):** [`zakura-quic.md`](zakura-quic.md) — dependency allowlist/denylist (`DEP-*`), `quinn-proto` policy (`QP-*`), public Rust API (`API-*`), metrics and trace schemas (`OBS-*`), Linux socket fast-path and driver cancel-safety (`SOCK-*`, `DRV-*`), platforms (`PLAT-*`), security review and KAT references (`SEC-*`), compatibility (`COMPAT-*`), and conformance matrix. Wire/TLS/admission/config behavior is governed by [`01`](01-quic-transport-and-identity.md) and [`02`](02-handshake-sessions-and-regulation.md).
- **Unmerged proposal spec:** [`wallet-transaction-submission.md`](wallet-transaction-submission.md) (paired with [`docs/design/p2p/wallet-transaction-submission.md`](../../design/p2p/wallet-transaction-submission.md)) — proposed `zakura-wallet/1` QUIC edge submission protocol on reserved stream kind `7` / capability bit `7`.
- **Deep-dive design, benchmark, and testing docs:** See [`docs/design/p2p/README.md`](../../design/p2p/README.md) for PQ handshake measurements, block-sync physical memory ledger, header-sync reactor internals, and declarative P2P property-testing guides.
- **Operator guides and ADRs:** [`docs/miner-mesh.md`](../../miner-mesh.md) (Miner Mesh operator guide), [`docs/decisions/zakura/0003-zakura-quic-transport.md`](../../decisions/zakura/0003-zakura-quic-transport.md) (QUIC transport ADR), and [`docs/specs/fork-aware-header-chain-engine.md`](../fork-aware-header-chain-engine.md) (local header-chain DAG and consensus engine).

# Zakura v2 P2P Stack — Design Documentation

This directory holds the architectural design guides, empirical evidence notes, and testing methodology for Zakura's native v2 P2P stack.
Normative wire formats, exact bounds, and close tables live in [`docs/specs/p2p/`](../../specs/p2p/README.md); when a design document and a specification disagree, the specification wins.

## Component Design Overviews (`00`–`09`)

Concise (~1-page) architectural overviews written for an experienced P2P engineer, paired 1:1 with [`docs/specs/p2p/00..09`](../../specs/p2p/README.md):

| # | Component | Design Overview | Normative Spec |
|---|---|---|---|
| **00** | Architecture & Registry | [00-architecture-and-registry.md](00-architecture-and-registry.md) | [Spec](../../specs/p2p/00-architecture-and-registry.md) |
| **01** | QUIC Transport & PQ Identity | [01-quic-transport-and-identity.md](01-quic-transport-and-identity.md) | [Spec](../../specs/p2p/01-quic-transport-and-identity.md) |
| **02** | Handshake, Sessions & Regulation | [02-handshake-sessions-and-regulation.md](02-handshake-sessions-and-regulation.md) | [Spec](../../specs/p2p/02-handshake-sessions-and-regulation.md) |
| **03** | Discovery | [03-reactor-discovery.md](03-reactor-discovery.md) | [Spec](../../specs/p2p/03-reactor-discovery.md) |
| **04** | Header Sync | [04-reactor-header-sync.md](04-reactor-header-sync.md) | [Spec](../../specs/p2p/04-reactor-header-sync.md) |
| **05** | Block Sync | [05-reactor-block-sync.md](05-reactor-block-sync.md) | [Spec](../../specs/p2p/05-reactor-block-sync.md) |
| **06** | Transaction Relay | [06-reactor-tx-relay.md](06-reactor-tx-relay.md) | [Spec](../../specs/p2p/06-reactor-tx-relay.md) |
| **07** | Block Propagation v1 (`bpv1`) | [07-reactor-bpv1.md](07-reactor-bpv1.md) | [Spec](../../specs/p2p/07-reactor-bpv1.md) |
| **08** | Miner Mesh Overlay | [08-overlay-miner-mesh.md](08-overlay-miner-mesh.md) | [Spec](../../specs/p2p/08-overlay-miner-mesh.md) |
| **09** | Node Integration & Dual Stack | [09-node-integration-and-dual-stack.md](09-node-integration-and-dual-stack.md) | [Spec](../../specs/p2p/09-node-integration-and-dual-stack.md) |

## Deep-Dive Evidence and Reactor Internals

- [PQ Handshake & Discovery Signature Parameters](pq-handshake-parameters.md) — ML-KEM-1024 + ML-DSA-65 selection rationale, Criterion/loopback measurements, `quinn-proto` long-credential packet-loss findings, and cold-discovery Regtest trials.
- [Block-Sync Resource Ledger](block-sync-resource-ledger.md) — physical memory accounting, `Transaction` boxing measurements, obligation/mutation audit, and host throughput/RSS benchmarks for regulated block sync v3.
- [Header-Sync Reactor Internals](header-sync-reactor-internals.md) — bounded early header refill, locator permit ownership, cached-offer opportunity tracking, cached-pass token bucket, and watch-first reactor fairness.

## Property Testing and Evidence

- [P2P Property Testing](property-testing.md) — declarative generated suites (`Item`, `Message`, `Frame`, real-QUIC `Stream conformance`) and anti-mirroring methodology.
- [Block-Sync Property Testing Infrastructure](property-testing-block-sync-infrastructure.md) — block-sync testkit, heap-allocator lifecycle peak measurements, probe env vars, and RocksDB storage concurrency benchmarks.
- [Header-Sync Property Testing](property-testing-header-sync.md) — header-sync v9 testkit, fuzz/load suites, and Apple M3 Ultra throughput and `Status`-flood latency evidence.

## Unmerged Proposals

- [Wallet Transaction Submission](wallet-transaction-submission.md) — proposed direct wallet-to-node QUIC submission (`zakura-wallet/1`, paired with [`docs/specs/p2p/wallet-transaction-submission.md`](../../specs/p2p/wallet-transaction-submission.md)).

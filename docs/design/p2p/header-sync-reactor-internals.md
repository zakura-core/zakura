# Header-sync reactor internals

This note records the internal scheduling, concurrency-ownership, and event-loop fairness mechanisms of Zakura's native header-sync reactor (`crates/zakura-network/src/zakura/header_sync/`).
For the high-level architecture see [04-reactor-header-sync.md](04-reactor-header-sync.md); for the normative wire protocol and local-policy limits see [`docs/specs/p2p/04-reactor-header-sync.md`](../../specs/p2p/04-reactor-header-sync.md).

## Bounded early header refill

Ordinary checkpoint body downloads stay supplied near the existing 4,000-header integrated window while preserving all memory and ownership bounds.

### Memory bounds

Active headers are not exclusively lazy disk reads: `HeaderChainRuntime` holds an `Arc<Mutex<HeaderChainEngine>>` that loads the retained graph into `MemHeaderStore`, where each `HeaderNode` retains an `Arc<block::Header>` and metadata, and requester pages occupy memory while receiving, preparing, and applying.
Early refill raises average utilization inside existing limits rather than enlarging them:

- Admitted header lead plus outstanding/staged header claims: the 4,000-header integrated window.
- Aggregate requester reservations and owned entries: the 4,000-header chunk budget.
- Durable non-finalized graph: the 65,536-node limit, including competing paths.
- Per-response wire/byte limits, per-peer negotiated limits, and existing body resident-memory, reorder, and reservation budgets.

### Refill rules

1. Reopen ordinary refill when the integrated window has room for one maximum checkpoint range plus its successor (`401` headers), putting the refill threshold at a lead of `3,599` inside the 4,000-header window rather than `2,000`. Coalesce smaller credit returns to avoid one-header durable transitions during bulk sync, while preserving the final partial-target exception near the tip.
2. Publish a normal selected-chain extension once it contains that checkpoint-sized batch, without waiting for the body backlog to drain or chasing credits freed during receipt. Full preparation and durable admission remain mandatory before exposing headers to body downloads.
3. Reconsider cached peer targets on closed-to-open capacity transitions when verified-body commits reopen refill headroom, without polling or scheduling a locator after every commit.
4. Preserve exact branch, repair, durable-headroom, and shared-budget checks; forks and auxiliary repair do not use the selected-extension early-publication shortcut.

## Locator operation ownership

Ordinary target slots and locator reads have separate lifetimes.
Each reactor owns 16 locator permits (`MAX_STAGED_TARGETS_V1`).
Dispatch acquires a permit before creating a locator future.
Eviction, disconnect, session replacement, and header authority changes can retire a target without releasing its read's permit; a repeated offer from the same peer coalesces with its existing query.

The port contract transfers a clone of that permit into the state read request, and the blocking state closure owns it through completion or unwinding.
Reactor and adapter timeouts drop their callers but cannot release the clone held by accepted state work, so the sum of pending locator operations and orphaned accepted reads is at most 16 within a reactor's capacity domain, even under identity churn.
Shutdown drops unaccepted futures; accepted closures retain their permits until exit.
This is a per-reactor bound, not a process-wide bound across independently constructed reactors.

At exhaustion, useful offers remain unspent: the reactor waits on the semaphore and immediately schedules cached offers when the last owner releases a permit.
A permanently stuck accepted operation permanently occupies its permit; a timeout cannot safely manufacture replacement capacity.
Read failures still consume their ordinary attempt, as required by the status-offer policy.

## Cached-offer scheduling opportunities

The end-of-event pass first compares five constant-size inputs: the root policy revision, queue ownership revision, claimed header count, available locator permits, and committed resource-stall state.
Unchanged inputs skip peer traversal, offer clones, sorting, and duplicate/headroom checks while leaving the deterministic priority order and immediate end-of-event scheduling unchanged.

Every `Status` is saved and considered synchronously for its sender, including a fresh attempt or changes to target, eligibility, and priority.
A still-blocked sender's changed offer does not itself create an opportunity for another peer and therefore does not invalidate the global pass; this rule does not depend on whole-`Status` equality or an allowlist of ignorable fields.

The root revision changes for session membership, explicit offer deferral, committed snapshots (including body-only advancement), every terminal subscription outcome, a pruned schema-1 round that re-arms its sender's status, and changes to an existing locator's effective virtual header claim (which uses the same negotiated, fair-share-capped count as ordinary headroom).
Header sync v9 holds an offer whose session still has a live subscription until that subscription ends, so the terminal outcome is an opportunity.
The queue revision changes on insertion, removal, target-hash replacement, or an awaiting request becoming active; no-op removals and metadata/priority updates that leave effective claims unchanged do not invalidate other peers' offers.

Capacity counters are read directly because the last RAII lease can drop outside a queue mutation.
A watch notification wakes the reactor on final header-capacity release; locator permits use their semaphore wakeup.

The cached key is captured **before** scanning so a release during the scan remains visible to the next pass rather than being swallowed by post-scan counters.
A pass that changes its own queue can trigger one further scan, after which unchanged blocked offers are quiescent again.

In the deterministic work test (covering 16, 64, 256, and 512 admitted peers across 300 end-of-event passes of duplicate-target or zero-headroom offers, compared against a control that clears the cache before each pass using `header_cached_offer_pass` trace rows):

| Admitted peers | Unconditional control | Opportunity tracking |
| --- | ---: | ---: |
| 16 | 4,800 | 0 |
| 64 | 19,200 | 0 |
| 256 | 76,800 | 0 |
| 512 | 153,600 | 0 |

Metadata-churn regressions (65 peers across 64 `Status` updates changing only `oldest_retained_height`, nonzero slot counts, priority, or non-binding limits) similarly drop from 4,160 extra visits to 0 while verifying that reducing a pending claim wakes an alternate, retargeting releases the old target, and newly eligible senders start immediately.

## Cached-pass budget

The opportunity key cannot tell a real cross-peer opportunity from one peer churning its own unstarted target between two hashes, which mutates the queue revision on every `Status`.
To prevent churn from buying repeated full passes that clone and sort every idle offer, full passes draw from a token bucket of 32 that refills one pass per millisecond (`CACHED_PASS_BURST`, `CACHED_PASS_REFILL`).

The refill clock restarts when a pass ends so time spent scanning earns no refill; otherwise a pass lasting a full interval would pay for the next pass back to back.
Past the burst, a pass of cost `P` consumes at most `P / (P + 1 ms)` of the reactor.
A changed key whose pass finds the bucket empty stays uncached and the refill joins the maintenance deadlines, scheduling the deferred opportunity at refill without needing a new `Status`.
The sender's own offer is still evaluated synchronously, so only cross-peer opportunities wait, and only when the key changes more than 1,000 times per second.

## Reactor loop fairness

### Lifecycle admission

Header-service lifecycle events use a bounded queue holding twice the configured header-service peer capacity, independent of the bounded wire-event queue.
Each admitted connection reserves room for both its connect notification and its eventual teardown.
Admission is keyed by peer and session generation, so a stale teardown cannot remove a replacement session while still releasing the old reservation.
The service waits for the reactor's admission acknowledgement before forwarding that session's messages, and a rejected lifecycle admission cancels that session rather than creating an unbounded waiter.

### Watch progress

Each reactor turn checks committed-state and VCT-repair watches before consuming at most one lifecycle event and one wire event, then yields to the executor.
This lets state changes wake a resource-stalled reactor even when `Status` traffic and connection churn keep both queues ready (closing the watch-starvation path under peer floods).

### Repair supplier history

VCT-repair supplier history is pruned when membership changes rather than on every `Status`-triggered assignment attempt.
Assignment still selects from currently connected peers and preserves prior attempts for retry rotation without allocating a full connected-peer set on every `Status`.

### Validation

Unit and loopback load tests exercise saturated `Status` and lifecycle queues, resource-stalled target resumption, repair-watch changes, service replacement/teardown across hundreds of generations, active repair phases at 16, 92, and 512 peers, and a 92-connection real-QUIC loopback load test (28 outbound, 64 inbound, 63 flooding `Status`) verifying watch progress and an honest peer's locator request.

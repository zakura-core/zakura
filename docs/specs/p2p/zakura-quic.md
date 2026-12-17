# Spec: `zakura-quic` transport crate contract

Status: normative crate and engineering contract (aligned with `origin/main` `f4df2a7e43` / `v1.10.1`).
This document is authoritative for the `zakura-quic` Rust crate's dependency policy (`DEP-*`), `quinn-proto` maintenance policy (`QP-*`), socket and driver architecture (`SOCK-*`, `DRV-*`), observability (`OBS-*`), public Rust API (`API-*`), compatibility governance (`COMPAT-*`), security review and KAT rules (`SEC-*`), CI platforms (`PLAT-*`), and conformance test matrix (§16).
[Decision 0003](../../decisions/zakura/0003-zakura-quic-transport.md) records the transport decision; prior spec version history (v0.1–v0.47) is preserved in git history.

For clean-room wire formats, post-quantum identity and TLS cryptography, pre-TLS admission policy, dialing, transport configuration keys, congestion control, stream priorities, peer memory budgeting, and migration behavior, the authoritative specifications are:

- [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) (QUIC wire profile, identity/key lists, TLS 1.3 RPK handshake, pre-TLS admission, dialing, CUBIC, transport config, migration)
- [`02-handshake-sessions-and-regulation.md`](02-handshake-sessions-and-regulation.md) (admission host folding, handshake cadences, dial reserve, inbound caps, peer memory budget)
- [`03-reactor-discovery.md`](03-reactor-discovery.md) (dual-signed discovery records)
- [`08-overlay-miner-mesh.md`](08-overlay-miner-mesh.md) (gateway earlier-`NodeId` settlement)

## 0. Conventions

- **MUST**, **MUST NOT**, **SHOULD** and **MAY** follow RFC 2119.
- Each requirement has an ID such as `SOCK-3`. Tests, PRs and review comments
  cite the ID.
- A change to this spec needs a PR that bumps the version above and names the
  changed IDs.

Terms:

- **Endpoint**: one `QuicEndpoint`. It runs one endpoint task per bound socket.
- **Endpoint task**: the task that owns one socket's `quinn_proto::Endpoint`
  (§6a).
- **Connection task**: the task that owns one `quinn_proto::Connection` (§6a).
- **Handle**: a `QuicEndpoint`, `Conn`, `SendStream` or `RecvStream`. Handles
  reach the tasks only through messages.
- **Iroh backend**: the transport before `zakura-quic`, Zakura's fork of Iroh 1.1.
- **Direct backend**: `zakura-quic`.
- **Socket factory**: what binds an endpoint's sockets, at bind and for each
  SOCK-9 rebind. The production factory binds OS UDP sockets. A simulation
  injects its own factory, whose sockets are **injected sockets**.
- **Endpoint inputs**: the randomness `bind_with` takes in place of the
  production sources: the endpoint RNG seed, the stateless-reset and Retry
  token keys, the connection ID generator, the client's initial destination
  connection ID, and the TLS random source and key-exchange groups (API-2).
- **Admitted IP**: the source IP of the `Incoming` that `admit` accepted, or the
  IP a dial connected to. It never changes for the life of the connection.

## 1. Goals

| ID | Goal | Met by |
| --- | --- | --- |
| G1 | Remove the Iroh wrapper packages and the noq fork, and add at most three new crates | §2 |
| G2 | Give Zakura control of every QUIC setting that affects throughput, latency or memory | §6, §9 |
| G3 | Refuse or limit an IP before the handshake allocates state | §7 |
| G4 | Report transport health per endpoint and per connection | §11 |
| G5 | Dropped in version 0.6: wire compatibility with Iroh 1.x | §13 |
| G6 | Keep key files unchanged (node IDs, and so bootstrap entries, changed once, in version 0.25) | §3 |
| G7 | Never lose application data in the transport, and never drop a packet on a busy socket | §6, §6a |

## 2. Dependencies

- **DEP-1.** The `zakurad` production graph MUST NOT contain `zakura-iroh`,
  `zakura-iroh-base`, `zakura-iroh-dns`, `zakura-iroh-relay`, `netwatch`,
  `netdev`, any `netlink-*`, any `n0-*`, any `hickory-*`, `papaya`, `seize`,
  `iroh-metrics`, `tokio-websockets`, any `noq*`, `quinn`, `quinn-udp`,
  `ed25519-dalek`, `nix` or `memoffset`. CI enforces the list with
  `cargo tree -e normal -i <pkg>` and fails on any hit.
- **DEP-2.** `zakura-quic` MAY depend directly on these packages and no others:
  `blake2b_simd`, `bytes`, `curve25519-dalek`, `futures`, `hex`, `libc`,
  `libcrux-ml-dsa`, `libcrux-ml-kem`, `metrics`, `quinn-proto`, `ring`,
  `rustls`, `rustls-pki-types`, `serde`, `socket2`, `thiserror`, `tokio`,
  `tracing`, `zakura-rt` and `zeroize`.
  - `libcrux-ml-kem` MUST enable its `mlkem1024` feature and no others, with
    default features off.
  - `libcrux-ml-dsa` MUST enable its `mldsa65` feature and no others, with
    default features off.
  - `data-encoding` MAY be added only if step 3 of PLAN §6 finds a deployed base32 key.
  - Any other dependency needs a spec change.
- **DEP-3.** `zakura-quic` MUST enable the `quinn-proto` feature `rustls-ring`
  and no others, with default features off.
- **DEP-4.** The workspace MUST take `quinn-proto` from crates.io at version
  0.11.19 or later, the first release with the GHSA-4w2j/qfwj and GHSA-hmxj
  fixes. A git source or a `[patch]` entry for `quinn-proto` MUST NOT appear.
- **DEP-6.** When Iroh is removed (PLAN step 10):
  - `cargo vet prune` MUST run;
  - `deny.toml` MUST lose every Iroh-only skip, ban and ignore;
  - `qa/supply-chain/iroh-1.1-audit-backlog.json` MUST be deleted.
- **DEP-7.** Zakura writes small, well-defined OS calls itself instead of
  taking a dependency. Only these items MAY contain `unsafe` code:

  | Item | Replaces | Budget |
  | --- | --- | --- |
  | `sys.rs` `unix_interface_ips` (`getifaddrs`, SOCK-10) | `nix`, `memoffset` | ~40 lines, 3 `unsafe` sites |
  | `socket.rs` `mod linux` (SOCK-13) | `quinn-udp` | ~480 lines, ~14 `unsafe` sites (**changed in 0.43**: `recvmmsg` adds one site) |

  Each item MUST carry `#[allow(unsafe_code)]` on the item alone, a
  `// SAFETY:` comment at each `unsafe` site and a test that runs in CI. An item
  that exceeds its budget needs a spec change.

## 3. Identity

Authoritative protocol rules for `NodeKey`, `NodeId`, `NodeSecretKey`, key lists, credentials, ML-DSA-65 tag `3`, and strict Ed25519 verification (`ID-1`–`ID-13`) live in [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) §4 (and discovery record signatures `ID-7` in [`03-reactor-discovery.md`](03-reactor-discovery.md) §4.2).

- Checked-in discovery record known-answer test vector (`ID-7`, `ID-13`): `crates/zakura-network/src/zakura/discovery/record_signature/record_kat.json`.

## 4. TLS profile

Authoritative protocol rules for TLS 1.3 RPK, composite signature scheme `0xFE65` (Ed25519 + ML-DSA-65), hybrid key exchange `X25519MLKEM1024` (`0xFE24`), peer `NodeId` and earlier-ID verification, and 0-RTT refusal (`TLS-1`–`TLS-10`) live in [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) §5.

- **TLS-11.** All TLS code lives in `zakura-quic/src/tls/`. Nothing outside that directory imports `rustls`.
- Checked-in composite signature known-answer test vector (`TLS-4`, `ID-13`): `crates/zakura-quic/src/composite/ed25519_mldsa65_kat.json`.

## 5. QUIC wire profile

Authoritative protocol rules for QUIC v1, ALPN `p2p-v2/5`, disabled GREASE/datagrams/unidirectional streams/NEW_TOKEN, `max_concurrent_bidi_streams`, `min_ack_delay`, and migration transport parameters (`WIRE-1`–`WIRE-14`) live in [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) §3. Any change to `WIRE-1`, `WIRE-2`, `WIRE-5`, `WIRE-6`, `WIRE-7`, or `WIRE-14` is a wire break (`WIRE-13`, `COMPAT-4`).

## 6. Endpoint and sockets

- **SOCK-1.** Bind addresses follow `[network.zakura] listen_addr`:
  - a set address binds exactly that address;
  - an unset address binds `127.0.0.1:0` and `[::1]:0`.
  Each bound socket gets its own endpoint task. A connection lives on the
  socket that created it for its whole life. Only an unset `listen_addr` binds
  more than one socket.
- **SOCK-2.** IPv6 sockets MUST set `IPV6_V6ONLY`.
- **SOCK-3.** When the production factory binds a socket, it MUST request
  `recv_buffer_bytes` and `send_buffer_bytes` through `socket2`'s
  `set_recv_buffer_size` and `set_send_buffer_size`. It MUST read both sizes
  back. SOCK-3 to SOCK-5 apply only to those sockets.
- **SOCK-4.** If a read-back size is below the request, the endpoint MUST log
  one `warn` line that names the requested size, the effective size and the
  sysctl to raise (`net.core.rmem_max` or `wmem_max`). Linux reports double the
  granted size; the comparison MUST account for that.
- **SOCK-5.** The effective sizes MUST be exported as gauges (OBS-1). An
  injected socket reports no buffer sizes: its `SocketStats::buffers` is all
  zeros, and it sets no gauge.
- **SOCK-6.** The send path MUST NOT drop a connection's packet because the
  socket returned `WouldBlock`. The connection task keeps the blocked transmit,
  waits until the socket is writable, and sends it before it polls
  `quinn-proto` for more. A stateless response from the endpoint task (Retry,
  `CONNECTION_REFUSED`, version negotiation or stateless reset) MAY be dropped;
  the peer retries.
- **SOCK-7.** On Linux, the endpoint MUST read the per-socket `drops` column from
  `/proc/net/udp` or `/proc/net/udp6`, matching the socket's inode. It reads
  every `kernel_drop_poll_secs` and exports the value as a counter (OBS-1). On
  other platforms the metric is absent. Only production sockets have an
  inode. An injected socket has none, so the endpoint doesn't start the poller
  for it.
- **SOCK-8.** GSO and GRO follow `gso` (CTRL-12) and SOCK-13. The endpoint sends
  no ECN marks and reads none, so `quinn-proto` reacts to loss only.
- **SOCK-9.** On a fatal socket error (not `WouldBlock` or `Interrupted`), the
  endpoint task MUST replace the socket once with a new socket on the same
  address, which the socket factory builds. It closes the old socket and waits up to 1 s for in-flight sends to
  release it, so the new bind doesn't fail with `EADDRINUSE`. Connection tasks
  drop what they would send while the rebind runs; `quinn-proto` counts it as
  loss and retransmits. If the rebind fails or the error repeats within 60 s,
  the endpoint MUST log the error and stop that socket's endpoint task. The
  60 s window MUST be measured on the runtime's monotonic clock, the one that
  drives `quinn-proto` timers, not on `std::time::Instant`.
- **SOCK-10.** `local_addrs()` returns the bound addresses. For an unspecified
  bind, the advertised-address logic in `zakura-network` lists interfaces itself
  through `libc::getifaddrs` (DEP-7), replacing netwatch.
- **SOCK-11.** Every `SocketAddr` that crosses the `zakura-quic` boundary MUST be
  canonical: an `::ffff:a.b.c.d` address becomes `a.b.c.d`. Other IPv6
  addresses keep their scope ID and flow info, because a link-local address
  needs its scope ID to be dialable.
- **SOCK-12.** When a socket is bound to an unspecified address, the endpoint
  MUST list the host's interface addresses every 5 s. When the list changes, it
  MUST tell every connection, which calls
  `quinn_proto::Connection::local_address_changed`. Each connection then
  forgets the local address it sends from, and the kernel picks a new one. The
  endpoint MUST NOT rebind a socket for a network change.
- **SOCK-13.** On Linux, the production socket type MUST use its own fast
  path (DEP-7):
  - `sendmsg` with a `UDP_SEGMENT` control message for GSO, probed once per
    process, at most 10 segments per send;
  - an `EIO` on a segmented send retries each of its datagrams unsegmented,
    through the same `sendmsg` path, so the batch keeps its source address
    and don't-fragment option. A retried datagram the socket refuses with
    `WouldBlock` is dropped as loss, unless none left yet: then the send
    returns `WouldBlock` and the connection keeps the transmit (SOCK-6).
    Three segmented sends in a row that fail with `EIO` disable GSO on that
    socket for good; a segmented send that succeeds resets the count.
    **Changed in 0.42.**
  - `recvmmsg` with `UDP_GRO`, up to 32 messages per call, splitting each
    GRO batch by the reported segment size. Each message has its own 64 KiB
    payload buffer, which the endpoint task keeps on the heap (2 MiB per
    socket). **Changed in 0.43.**
  - `IP_PKTINFO` and `IPV6_RECVPKTINFO` only on unspecified binds, so a reply
    leaves from the address the peer used;
  - `IP_MTU_DISCOVER` and `IPV6_MTU_DISCOVER` set to `PMTUDISC_PROBE`. MTU
    discovery (CTRL-14) runs only when that option succeeds;
  - fixed-size, aligned control buffers. The parser MUST bounds-check every
    control-message length, and a receive with `MSG_TRUNC` or `MSG_CTRUNC`
    MUST drop the datagram.

  Other platforms use plain tokio `send_to` and `recv_from` without offloads.
  A receive loop MUST NOT spin on a persistent error (GHSA-6pp4).

  An injected socket reports no GSO, sends one datagram per transmit and
  doesn't allow MTU discovery. The GSO probe never runs for it.

## 6a. Driver

The driver follows the P2P stack's routine and reactor pattern. No lock guards a
`quinn-proto` object.

- **DRV-1.** One endpoint task per socket owns the `quinn_proto::Endpoint`, the
  socket's receive side, the connection table and admission (§7).
- **DRV-2.** One connection task per connection owns the
  `quinn_proto::Connection`, its timer and every stream's transport state. It
  loops `handle_event`, `handle_timeout`, `poll_transmit` and
  `poll_endpoint_events`, and sends its own datagrams. Pacing comes from
  `quinn-proto` through `poll_timeout`.
- **DRV-3.** The endpoint task routes each datagram to its connection over a
  queue bounded at 16 MiB of datagram bytes. When the queue is full, the
  endpoint task MUST drop the datagram and count it, per socket
  (`zakura.quic.endpoint.queue_drops`) and per connection (`ConnLoad`,
  `DriverStats`). The peer retransmits, but each drop costs it a congestion
  event, so the budget covers what one endpoint wakeup can route at 10 Gbit/s.
  A byte budget, not a datagram count, also bounds memory against 64 KiB
  datagrams. The endpoint MUST give each datagram of a GRO batch its own
  allocation: `quinn-proto` keeps received stream data as slices of its
  datagram, so a shared batch would let one buffered chunk pin up to 64 KiB.
  Control events from `quinn-proto` use a separate queue that never drops.
- **DRV-4.** Handles reach a connection task over one ordered command channel
  per connection. Each read or write is a request with a one-shot reply.
  - A `RecvStream` has at most one read in flight.
  - A `SendStream` pipelines writes. A write returns once at most 64 KiB
    (`WRITE_AHEAD_BYTES`) of that stream's data waits at the connection task
    for `quinn-proto`. An earlier write's failure surfaces on a later write.
    The bound decides when the caller resumes, not how much one call hands
    over: a blocked call's whole chunk waits at the task until the peer's
    flow control takes it. A peer that stops reading therefore pins each
    blocked writer's chunk plus 64 KiB per stream, so the application bounds
    chunk size and concurrent writers (V12 F-70).
    Without write-ahead, each write cost a round trip to the
    connection task and its own packet.
- **DRV-5.** Cancelling a read or write future MUST NOT lose or reorder stream
  data. The handle keeps the cancelled request's reply, and its next call
  waits for that reply first.
- **DRV-6.** The connection task reads a stream from `quinn-proto` only when
  the application asks for data. Flow-control credit therefore follows what
  the application consumes, and Zakura's stream queue limits reach the peer as
  flow control.
  A read takes at most the bytes it asked for, capped at 256 KiB
  (`READ_BATCH_BYTES`). `read` and `read_exact` ask for at least 64 KiB
  (`READ_AHEAD_BYTES`), so a run of small frames costs one request. A
  frame-header read therefore leaves a body beyond 64 KiB in `quinn-proto`,
  under the peer's flow control, until the application asks for it.
  **Changed in 0.44** (was 4 KiB).
- **DRV-7.** Dropping the last `Conn` handle closes the connection with code 0.
  Stream handles hold the connection open. Dropping the last `QuicEndpoint`
  handle closes the endpoint (API-7).
- **DRV-8.** The connection task MUST serve its local inputs (commands,
  shutdown, timers, the sampler) before the datagram queue. Local inputs are
  bounded (DRV-4) and wait on network progress, while a peer can keep the
  queue full; serving datagrams first would let a flood starve `close`,
  `set_limits` and PATH-3. The endpoint task likewise MUST serve its events,
  commands, task reaping, close deadline and counter flush before the socket.
  One endpoint wakeup makes at most 32 receive calls and routes at most 64
  datagrams or GRO batches. **Changed in 0.43.**
  Both tasks MUST yield to the runtime between input or transmit batches, so
  a busy peer can't hold a worker thread.
- **DRV-9.** When the peer sends STOP_SENDING, the connection task MUST fail
  the stream's pending writes and send RESET_STREAM with the peer's code
  (RFC 9000 §3.5). `quinn-proto` leaves the reset to the application. Without
  it the peer never learns the final size and never frees the stream, so each
  stop would cost the sender one stream credit for the connection's life.
  For a peer-opened stream this node hasn't accepted yet, the task MUST keep
  the code and send the reset on accept, because `quinn-proto` counts a
  remote send stream only from acceptance. A later write on the accepted
  stream gets `Stopped(code)`, and `SendStream::stopped` resolves with the
  code. Each stream has its own slot for the code, so a stop wakes only that
  stream's waiters. A short lock guards the slot map, never a `quinn-proto`
  object. The task keeps its own copy of each code for writes and accepts,
  so it takes the lock only on a stop and when a handle finishes, resets or
  drops. The task drops a stream's slot once its handle finishes, resets or
  drops, so the slots are bounded by the open streams.
- **DRV-10.** `open_bi` and `accept_bi` are cancel safe. If the caller drops
  the call after the connection task replied, the stream goes to the next
  caller. A lost stream ID would hold its stream open, and its credit, for the
  connection's life.

## 7. Admission

Authoritative protocol rules for pre-TLS admission ordering, pending-handshake caps, Retry threshold, handshake timeout, live connection caps, and closing-connection drain allowances (`ADM-1`–`ADM-13`) live in [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) §6 and [`02-handshake-sessions-and-regulation.md`](02-handshake-sessions-and-regulation.md) §9 (admission host folding, per-IP and node-wide handshake cadences, dial reserve, and inbound slot caps).

## 8. Dialing

Authoritative protocol rules for self-dial refusal, address canonicalization and happy-eyeballs dialing, handshake deadlines, ALPN-mismatch handling, 1-RTT Initial hello padding, and earlier-`NodeId` dialing and peer registration (`DIAL-1`–`DIAL-10`) live in [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) §4.7, §5, and §7, [`02-handshake-sessions-and-regulation.md`](02-handshake-sessions-and-regulation.md) §5.3 and §9, and [`08-overlay-miner-mesh.md`](08-overlay-miner-mesh.md) §5.5.

## 9. Transport control

Authoritative protocol rules for congestion control (`CTRL-3` RFC 9438 idle-adjusted CUBIC, `CTRL-4` `512 KiB` initial window, `CTRL-41` `min_window_bytes`), send buffering (`CTRL-42` `unsent_low_watermark_bytes`), fixed loss-detection and `send_fairness` settings (`CTRL-31`–`CTRL-32`), peer memory budgeting (`CTRL-26`), and stream send priorities (`CTRL-40`) live in [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) §8–§9, [`02-handshake-sessions-and-regulation.md`](02-handshake-sessions-and-regulation.md) §9.7, and [`00-architecture-and-registry.md`](00-architecture-and-registry.md) §4.3.

### 9.1 Configuration keys

Every `[network.zakura.quic]` key, default, and validation range (`CTRL-0`–`CTRL-25`, `CTRL-41`–`CTRL-42`) is specified in [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) §9.
Setting `[network.zakura] nat_traversal = true` fails at startup because `zakura-quic` removed QUIC hole punching (`nat_traversal = false` remains accepted for config compatibility).

## 10. Migration

Authoritative rules for single-path peer migration, admitted-IP invariance, and post-migration ban enforcement (`PATH-3`–`PATH-4`) live in [`01-quic-transport-and-identity.md`](01-quic-transport-and-identity.md) §6 and §8.

## 11. Observability

### 11.1 Metrics

- **OBS-1.** The endpoint MUST export these metrics through the `metrics` crate:

| Name | Kind | Meaning |
| --- | --- | --- |
| `zakura.quic.socket.recv_buffer_bytes` | gauge | Effective `SO_RCVBUF` (SOCK-3) |
| `zakura.quic.socket.send_buffer_bytes` | gauge | Effective `SO_SNDBUF` |
| `zakura.quic.socket.kernel_drops` | counter | `/proc/net/udp` drops for this socket (SOCK-7) |
| `zakura.quic.socket.rebinds` | counter | SOCK-9 rebinds |
| `zakura.quic.socket.recv_calls` / `.datagrams_received` | counter | Receive system calls that returned a datagram, and the datagrams they returned; the ratio is the `recvmmsg` and GRO batch size (OBS-12) |
| `zakura.quic.socket.transmits` / `.datagrams_sent` | counter | Send system calls and the datagrams they carried; the ratio is the GSO batch size (OBS-12) |
| `zakura.quic.socket.recv_truncated` | counter | Datagrams dropped for `MSG_TRUNC` or `MSG_CTRUNC` (SOCK-13) |
| `zakura.quic.socket.send_dropped` / `.send_errors` | counter | Sends dropped for a droppable error (an oversized MTU probe, a vanished source address, a retried datagram the socket refused after GSO `EIO`), and other send errors |
| `zakura.quic.socket.gso_eio` | counter | Segmented sends that failed with `EIO` and went out again unsegmented (SOCK-13) |
| `zakura.quic.endpoint.queue_drops` | counter | Datagrams dropped at a full connection queue (DRV-3) |
| `zakura.quic.network_changes` | counter | SOCK-12 interface changes passed to connections |
| `zakura.quic.incoming.accepted` / `.refused` / `.retried` / `.ignored` | counter | ADM-2 outcomes, one per `Incoming` (ADM-1) |
| `zakura.quic.handshake.completed` / `.failed` / `.timed_out` | counter | Handshake results |
| `zakura.quic.handshake.duration_seconds` | histogram | Accept or dial to handshake complete |
| `zakura.quic.tls.key_exchange` | counter | TLS key exchanges completed, labelled `group`: `X25519MLKEM1024` for the hybrid (TLS-9), which rustls has no name for, or rustls' name `X25519` for the hybrid's classical half, which a production endpoint never completes. An exchange completes before the peer is authenticated, so its handshake can still fail |
| `zakura.quic.tls.signature_verified` | counter | Peer handshake signatures verified, labelled `scheme`: `ed25519_mldsa65` for the TLS-4 composite, counted once both halves verify |
| `zakura.quic.connections` | gauge | Open connections |
| `zakura.quic.connections.held` | gauge | ADM-12 live slots held: handshakes, dial attempts and open connections |
| `zakura.quic.connections.closing` | gauge | ADM-13 closed connections not yet drained |
| `zakura.quic.connections.closing_full` | counter | Closes that skipped their drain because the ADM-13 allowance was full |
| `zakura.quic.dial.attempts` / `.alpn_mismatch` | counter | DIAL-3, DIAL-5 |
| `zakura.quic.paths.closed_banned` | counter | PATH-3 closes |
| `zakura.quic.packets.lost` | counter | Sum of `PathStats::lost_packets` deltas |
| `zakura.quic.congestion_events` | counter | Sum of `PathStats::congestion_events` deltas |
| `zakura.quic.bytes.sent` / `.received` | counter | UDP payload bytes |
| `zakura.quic.path.rtt_seconds` | histogram | Sampled every 10 s per connection |
| `zakura.quic.path.cwnd_bytes` | histogram | Sampled every 10 s per connection |

- **OBS-2.** Metrics MUST NOT carry per-peer labels. Per-connection detail goes
  to OBS-3. A label value comes from a fixed set this node names, never from
  bytes a peer sent.
- **OBS-3.** When `[network.zakura] trace_dir` is set, Zakura MUST write one
  `quic_conn` JSONL row per connection every 10 s and on close. The endpoint
  delivers each sample to a `ConnObserver` callback, because `zakura-quic`
  doesn't depend on Zakura's trace crate. Each row holds `event` (`sample` or
  `closed`), `conn`, `direction` (`inbound` or `outbound`), `peer`,
  `admitted_ip`, `rtt_micros`, `cwnd`, `lost_packets`,
  `congestion_events`, `bytes_sent`, `bytes_received`, `current_mtu`,
  `bytes_in_flight`, `send_blocked_micros` and `close_reason`. For a close this
  node made, `close_reason` names the cause: the application's code and
  reason, `banned path`, `endpoint shutdown`, `all handles dropped` or
  `handshake abandoned`. `conn` is `Conn::stable_id`, which Zakura also uses
  as the `conn` column of its other tables, so rows join with `conn.jsonl` on
  `conn`. `peer` is the hashed peer label the other tables use.
  `admitted_ip` follows `expose_peer_addresses`: it is `v4redacted` or
  `v6redacted` unless that is set.
- **OBS-4.** `Conn::stats()` MUST return a `ConnStats` with three parts:
  - `connection`: `quinn-proto`'s `ConnectionStats`, with UDP, frame and path
    stats;
  - `congestion`: the OBS-12 controller stats;
  - `driver`: the OBS-12 driver counters.
- **OBS-12.** The endpoint MUST expose these low-level stats without a fork:
  - `quinn-proto`'s `ConnectionStats`: RTT, congestion window, congestion
    events, lost packets and bytes, MTU and black holes; UDP datagrams, bytes
    and I/O calls in each direction; and per-frame-type counts, including
    `DATA_BLOCKED` and `STREAM_DATA_BLOCKED`.
  - An instrumented congestion controller that wraps Cubic or NewReno through
    `congestion_controller_factory`. It reports the window, the slow-start
    threshold, the pacing rate, bytes in flight and the app-limited flag after
    the last ACK batch, and acknowledged bytes.
  - Driver counters per connection: bytes Zakura handed over that
    `quinn-proto` hasn't accepted yet, the time writes waited on flow control
    or the send window, send system calls, datagrams sent and datagrams routed
    in.
  - Socket counters per socket (`SocketStats`): receive calls, datagrams
    received, queue drops (DRV-3) and whether GSO is on.

  Per-stream unacknowledged bytes and the retransmit queue size need a fork,
  so the endpoint doesn't report them.

### 11.2 Logs

- **OBS-10.** Logs use the target `zakura_quic`. Startup MUST log once at
  `info`: bound addresses, effective buffers, GSO state, congestion controller
  and ALPNs.
- **OBS-11.** Per-packet and per-`Incoming` events log at `trace` only.

## 12. API

The public surface of `zakura-quic`. Changing it is a semver change of the crate.

- **API-1.** Identity: `NodeId`, `NodeKey`, `NodeKeyList`, `NodeCredential`,
  `NodeSecretKey` and `NodeAddr { id, direct: Vec<SocketAddr> }`. A dial
  requires a credential that proves the node is `id` (TLS-7).
  `NodeCredential` entries are `CredentialKey::Full` or
  `CredentialKey::Fingerprint` (ID-12), and
  `NodeCredential::with_fingerprint_only(tag)` gives a full key as its
  fingerprint. `MAX_EARLIER_NODE_IDS` is the most earlier IDs one handshake
  proves (TLS-8). A `NodeSecretKey` carries
  the node's credential: its Ed25519 and ML-DSA-65 keys (ID-13), or one set
  with `with_credential`, which MUST hold both. For a discovery record's
  ML-DSA-65 signature (ID-7), `NodeSecretKey::sign_record_ml_dsa_65` signs,
  `verify_record_ml_dsa_65` checks a full key against a key list's entry
  and the signature with it, and `NodeKeyList::contains_tag` says whether
  a list names a key of a scheme.
- **API-2.** `QuicEndpoint`:
  - `bind(secret, &QuicBindConfig, &QuicConfig) -> Result<QuicEndpoint, BindError>`;
  - `bind_with(secret, &QuicBindConfig, &QuicConfig, impl SocketFactory, EndpointInputs)`,
    which binds every socket through the factory and takes its randomness
    from the endpoint inputs. An input left unset keeps its production
    source, so `bind` is `bind_with` with the production factory and
    `EndpointInputs::default()`. The public types it takes are the socket
    trait `UdpIo`, its receive metadata `RecvMeta`, `SocketFactory` and its
    `BoundSocket`, and `EndpointInputs`. The crate re-exports the
    `quinn-proto` and rustls items these name: `Transmit`, `ConnectionId`,
    `ConnectionIdGenerator`, `HmacKey`, `HandshakeTokenKey`, `SecureRandom`
    and `SupportedKxGroup`;
  - `local_id()`, `local_addrs()`,
    `socket_stats()`, `connection_count()`
    and `has_dial_capacity()` / `has_discovery_capacity()` (ADM-12),
    `closing_connection_count()` (ADM-13), `network_changes()` and `config()`;
  - `set_conn_observer(ConnObserver)` for OBS-3;
  - `connect_discovery(NodeAddr, alpns: &[&[u8]]) -> Result<Conn, ConnectError>`
    uses ADM-12's discovery ceiling and otherwise follows `connect`.
  - `connect(NodeAddr, alpns: &[&[u8]]) -> Result<Conn, ConnectError>`, which
    offers `alpns` in order; an empty list fails with
    `ConnectFailed(AlpnMismatch)`;
  - `serve(impl Acceptor) -> Result<(), BindError>`, which starts admission on
    every endpoint task;
  - `shutdown(&self)`. `QuicEndpoint` is a cheap clone.
- **API-3.** `trait Acceptor: Send + Sync + 'static`:
  - `fn admit(&self, incoming: &IncomingInfo) -> Admit`;
  - `fn alpns(&self) -> Vec<Vec<u8>>`, in preference order;
  - `fn handle(&self, conn: Conn) -> BoxFuture<'static, ()>`; `Conn::alpn()`
    carries the negotiated ALPN. Work done in `handle` before it returns the
    future runs while the handshake still counts as pending (ADM-7);
  - `fn is_banned(&self, ip: IpAddr) -> bool`, default `false`, for PATH-3;
  - `fn pending_group(&self, ip: IpAddr) -> IpAddr`, default `ip`, the group
    that ADM-7 counts the IP's pending handshakes under. It must not block
    (ADM-4);
  - `fn cancel_admission(&self, incoming: &IncomingInfo)`, default no-op. The
    endpoint calls it on its own task, after `admit` returned `Accept`, when
    the attempt never starts TLS: rule 3 or 5 of ADM-3, a full ADM-12 cap, or
    a first packet that `quinn-proto` rejects. The acceptor returns any charge
    `admit` took, so a source whose attempt never reached TLS pays nothing.
    A hello that spans two datagrams (ADM-1) starts TLS with its first, so
    one that TLS rejects on its content, such as a hello with no ALPN in
    common, fails as a handshake and keeps its charge. The same hello in one
    datagram is rejected as a first packet;
  - `fn finish_admission(&self, handed_off: bool)`, default no-op. The
    endpoint calls it once for every accepted attempt not cancelled above,
    when ADM-7 stops counting it. `handed_off` is true when `handle` has
    already taken over the attempt's accounting; otherwise the acceptor
    releases what `admit` reserved.
- **API-4.** `Conn`:
  - `remote_id()`, `remote_key_list()` and `remote_key()`, all from the
    credential the peer proved in TLS (TLS-8).
  - `dialed_id()`, the `NodeId` a dial named, or `None` on an accepted
    connection (TLS-7).
  - `remote_earlier_ids()`, the IDs the peer had before it added keys, as
    far as the handshake proved them, on a dial and on an accepted
    connection (TLS-8).
  - `admitted_ip()`, `admitted_addr()`, `admitted_at()`,
    `source_validated()`, `alpn()` and `stable_id()`.
    `source_validated()` is
    `IncomingInfo::validated` for an inbound connection, and true for an
    outbound one. `admitted_at()` is the instant of the endpoint's `Accept`
    for an inbound connection, and the start of the winning attempt for an
    outbound one;
  - `open_bi()`, `accept_bi()`, `close(code, reason)`, `closed()` and
    `close_reason()`;
  - `async stats() -> Option<ConnStats>`, `None` once the connection task has
    exited;
  - `load()` and `set_limits(ConnLimits)` (API-9).
  Dropping the last `Conn` handle closes the connection (DRV-7).
- **API-5.** Streams are `zakura-quic`'s own `SendStream` and `RecvStream`
  (DRV-4, DRV-5). A `SendStream` write may return before `quinn-proto` accepts
  its data, so a write error can belong to an earlier write (DRV-4):
  - `SendStream`: `write_all`, `write_chunk` (no copy), `set_priority`,
    `priority`, `finish`, `reset` and `stopped`. `set_priority` maps to
    `quinn-proto`'s stream priority (higher first) and is ordered with the
    stream's writes. `priority` returns the value the handle last set.
    `stopped` returns a future that doesn't borrow the handle. It resolves
    with the peer's STOP_SENDING code (DRV-9), or with the close reason once
    the connection closes. It costs no task, and a stop wakes only that
    stream's waiters, so an application can race it against per-request
    work;
  - `RecvStream`: `read`, `read_chunk`, `read_exact`, `read_to_end`, `stop`
    and `hold_credit` (API-10).
  The crate defines `WriteError`, `ReadError`, `ReadExactError`,
  `ReadToEndError` and `ClosedStream`. It re-exports `quinn-proto`'s `VarInt`,
  `ConnectionError`, `ConnectionStats`, `PathStats`, `UdpStats` and
  `FrameStats`.
- **API-6.** Errors: `ConnectError` has the variants `SelfDial`,
  `NoUsableAddress`, `AlpnMismatch`, `HandshakeTimeout`, `Refused`, `WrongIdentity`,
  `ConnectionLimit` (ADM-12), `Endpoint(quinn_proto::ConnectError)`, `Tls` and
  `Transport(quinn_proto::ConnectionError)`.
  `Endpoint` covers local endpoint failures such as a stopping endpoint; `Tls`
  covers other TLS alerts. `BindError` and `ConfigError` name the failing key
  or address.
- **API-7.** `shutdown` MUST:
  1. stop accepting;
  2. close every connection with application code 0;
  3. wait for every connection to drain, for at most 3 s;
  4. drop the sockets.

  An endpoint task that hasn't stopped 1 s after the drain bound is aborted,
  and dropping the task closes its socket, so `shutdown` never returns with a
  socket still bound.

  Dropping the last `QuicEndpoint` handle without `shutdown` MUST still stop
  accepting, close every connection with code 0 and free the sockets.
  Spawned tasks MUST NOT hold a handle that keeps the endpoint alive.
  That includes a task waiting on a peer's handshake. After `shutdown`, other
  handles stay valid but can no longer dial or serve.
- **API-8.** The testkit's `LocalEndpointFactory` MUST build `zakura-quic`
  endpoints bound to `127.0.0.1:0` with production settings, except where a test
  overrides a `QuicConfig` field.
- **API-9.** DoS controls. The application decides policy; the transport gives
  it the state and the levers, without per-packet calls:
  - `Conn::set_limits(ConnLimits)` changes the connection-level receive
    window, send window and the peer's bidirectional stream limit at runtime.
    The connection task applies it in order with the connection's other
    commands. Raised limits reach the peer at once; lowered limits take effect
    as the peer spends credit it already holds, because QUIC never revokes
    granted credit.
  - `Conn::load() -> ConnLoad` reads a snapshot the connection task publishes
    at most every `LOAD_INTERVAL` (50 ms) while active, and once more when it
    goes idle. It never waits on the connection task. It holds the peer's
    current address, delivered and queued stream bytes, blocked send streams,
    queued datagram bytes and queue drops (DRV-3), the peer's open streams,
    the current limits, received UDP and frame counters (ACK, PING, STREAM,
    `DATA_BLOCKED`, `STREAM_DATA_BLOCKED`, `RESET_STREAM` and the rest) and
    send errors.
  - `quinn-proto` 0.11 exposes neither the unread bytes in its receive
    buffers nor a runtime per-stream receive window. The receive windows bound
    both: a peer holds at most `receive_window` of unread data per connection,
    and CTRL-26 bounds the sum across admitted connections.
- **API-10.** Credit holds. `RecvStream::hold_credit(bytes)` returns a
  `CreditHold` for bytes the application has read but still keeps. The
  connection task subtracts every live hold from the receive window, so
  unread bytes plus held bytes stay within the window `set_limits` gave.
  - The hold travels with the stream's next command (read, stop or drop), so
    the task applies it in order with the reads it covers. Read-ahead lets
    a hold reach the task after its bytes were read, which can over-grant by
    at most the stream's read-ahead (64 KiB) per stream.
  - Dropping a `CreditHold` adds its bytes to a per-connection counter and
    wakes the task only when the counter leaves zero. The task takes the
    released total once per drive loop.
  - `quinn-proto` queues a MAX_DATA frame for every grow. The task gives it a
    grow at once only when the grow reaches an eighth of the window, which
    is `quinn-proto`'s own rule for read credit, or when the window
    `quinn-proto` has is at or below half. A smaller grow waits up to 10 ms
    (`CREDIT_FLUSH_DELAY`) for more releases, and the task's timer covers the
    wait. A shrink and a `set_limits` window apply at once. **Changed in
    0.41.**
  - A shrink below the bytes already granted becomes `quinn-proto` debt that
    later reads repay first, so the peer never gains credit while a hold
    covers it.

## 13. Compatibility

Version 0.6 drops Iroh compatibility (decided 2026-10-07). Moving from the noq
fork to `quinn-proto` changes the wire profile (§17d), so the ALPN moved from
`p2p-v2/2` to `p2p-v2/3` under COMPAT-4. A node on `p2p-v2/3` and a node on an
older release reach each other only over the legacy protocol, and
`p2p_stack = "dual"` nodes bridge the two (COMPAT-7).

Version 0.25 changes what a node ID is (ID-9, ID-12) and requires the
hybrid key exchange (TLS-9), so every node's ID changed and the ALPN moved
from `p2p-v2/3` to `p2p-v2/4` under COMPAT-8. This
release doesn't keep `p2p-v2/3` in its range as COMPAT-12 suggests, because
a node would be known by a different ID on each version. Nodes on the two
ALPNs reach each other over the legacy protocol, as above.

Version 0.29 moves the key exchange to ML-KEM-1024 and the signature to
ML-DSA-65 (TLS-4, TLS-9, ID-13), which changes every node's ID again, so the
ALPN moved from `p2p-v2/4` to `p2p-v2/5` under COMPAT-8. For the same reason
as before, this release doesn't keep `p2p-v2/4` in its range. A release that
speaks `p2p-v2/4`, such as v1.9.0-rc2, reaches this one only over the legacy
protocol.

- **COMPAT-4.** A wire break (a WIRE-13 change, a moved `quinn-proto`
  codepoint, or a `quinn-proto` release that changes the transport
  parameters) MUST bump the ALPN to the next `p2p-v2/N`. The endpoint MUST NOT
  advertise an ALPN whose wire profile it doesn't match.
- **COMPAT-5.** QUIC version numbers other than v1 are reserved for a future
  Noise handshake. That backend MUST NOT change the v1 TLS profile.
- **COMPAT-7.** After an ALPN bump, a `p2p_stack = "dual"` node MUST fall back
  to legacy for a peer on the other ALPN without a stall: the native dial
  fails within the handshake bound with an ALPN error, and DIAL-5 backs off.
  `p2p_stack = "zakura"` nodes lose peers on the other ALPN until they upgrade.
  A dual node's handshake MUST also return the legacy connection when the
  upgrade's native connection hasn't registered before the handshake would
  time out, for example because a firewall drops UDP. The caller's identity
  policy can still close it, as DIAL-10 does for a pinned peer. Zakura gives
  up the hand-off 200 ms before its 3 s handshake timeout on both ends,
  counting an outbound TCP connect against that timeout. The responder
  registers first and can close TCP just before the initiator gives up, so
  the initiator's upgrade dial still keeps a connection of its own that
  registers before its in-flight attempt's bound.

### 13.1 Extensibility

The `p2p-v2/5` cohort is the native hard break that every later change has
to ride; version 0.29 broke `p2p-v2/4` on purpose, to raise the key exchange
to security category 5 and the signature to category 3 while only our own
fleet spoke it. These rules let a later release make a soft change, one that
this release tolerates, and keep each hard change explicit.

- **COMPAT-8.** A hard break MUST bump the Zakura protocol version and the
  ALPN (COMPAT-4). A hard break is a change this release can't parse or would
  misread under the rules below.
- **COMPAT-9.** A per-stream protocol MUST change through a new stream
  version with its own capability bit. Peers select the highest stream version
  whose bit both sides accepted in the control exchange, so the selection is
  negotiated per hop. A stream decoder MAY therefore reject unknown message
  types and trailing bytes; a new message type comes with a new stream version.
- **COMPAT-10.** A node record (discovery `Hello` and `Peers`) is relayed
  third-party data that no hop can negotiate. The record body ends in an
  extension area, signed with the body and kept verbatim, so a node
  verifies and relays a record whose extensions it doesn't understand. New
  record contents, new address kinds included, MUST go in that area as TLVs
  (`u16` type, `u16` length, value), before the two TLVs that end it: the
  author's ML-DSA-65 key and record signature, types 1 and 2 (ID-7). A
  reader MUST ignore an unknown TLV.
  Because new contents go only in that area, every record a conformant relay
  sends decodes. A record whose body doesn't decode therefore fails its
  message, as a framing error does. The record format version in the
  signature pre-image changes only when the fixed fields change, which is a
  hard break.
- **COMPAT-11.** Control hello and ack fields are append-only. A later release
  appends fields after the ones this release knows and raises
  `control_version`. This release accepts a `control_version` at or above its
  own, parses its known prefix and ignores the rest, up to the control payload
  cap. The legacy TCP upgrade prelude stays strict.
- **COMPAT-12.** A release that makes a hard break SHOULD keep the previous
  protocol version in its supported range (WIRE-2) while it can still speak
  it. Releases with overlapping ranges then negotiate the newest shared
  version, and an upgrade doesn't split the native network. Only peers with
  no shared version fall back under COMPAT-7.
- **COMPAT-13.** A release that adds a signature scheme SHOULD NOT strand
  the nodes that hold earlier IDs. This release already does its part: it
  reads a longer credential (ID-10), accepts it on a dial to the earlier ID
  (TLS-7), follows the node to its new ID (DIAL-9), keeps its pins and
  gateway places with it (DIAL-10) and reads a fingerprint-only entry
  (ID-12). The release that adds the scheme does the
  rest:
  - a listener keeps the earlier scheme's keys in full in its credential
    while it still accepts that scheme, and signs with the scheme the
    dialer offers;
  - a dialer that holds the node's key list, from a discovery record,
    offers only the scheme whose keys that list names;
  - a dialer that holds only the `NodeId` offers the new scheme first. If
    the credential passes TLS-7's rule 1 for the dialed ID but the
    signature used a key outside that list, the node has probably added
    the key, and the dialer redials once offering only the earlier scheme;
  - when a node stops signing with a key, it sends the key as its
    fingerprint (ID-12), so its `NodeId` doesn't change a second time. A
    dial to an ID that names only retired signing keys then fails, so a
    release SHOULD retire a key only after the IDs that depend on it have
    had time to be replaced.

  These later steps are a plan, not rules this release implements. This
  release offers one scheme.

  That release also has to teach `zakura-network` that a node's earlier
  IDs name the node itself. The transport already refuses the dial
  (DIAL-1), but three places compare a `NodeId` with the local one exactly:
  dropping the node's own `zakura.bootstrap_peers` entry, taking advertised
  addresses from such an entry, and refusing its own record at import. Left
  as they are, a self-entry under an earlier ID is redialed into a
  self-dial error for as long as it is configured, and its addresses leave
  the node's advertised record.

  The room for this is what this release's readers accept:
  - A list holds 32 entries (ID-8), two of them the Ed25519 and ML-DSA-65
    keys, and a retired key keeps its entry as a fingerprint, so a node
    ID's line can take 30 more keys.
  - Each new key takes a tag above every tag defined before it (ID-8).
    This binds every later release: tags are handed out in increasing
    order, 4 next, and a node adds keys in that order. A dial to an
    earlier ID is accepted only for a prefix of the list (TLS-7), so a
    node that added a key under a lower tag would lose the IDs it had.
  - A key longer than 2,592 bytes is refused, and so is a credential
    longer than 10,385 bytes (ID-12). The second limit is the one a
    release reaches first: beside the two keys of this release it leaves
    8,392 bytes, which is three ML-DSA-87 keys in full, or one key in full
    and many retired ones. A release that adds a key SHOULD retire an
    earlier one to its 36-byte fingerprint entry before the credential
    nears the limit.

  An upgrade that needs more than any of these is a hard break (COMPAT-8).

  One cost of a longer credential under `quinn-proto`'s ~12 KiB initial
  congestion window is known. With this release's credential, 1,993 bytes,
  the listener's first flight is about 7.9 KB, and a dial recovers when the
  datagram that starts the listener's ServerHello is lost. With the largest
  credential and `initial_window_bytes` unset (`quinn-proto`'s default), it
  doesn't: the dial fails at the handshake deadline (ADM-6), bounded and
  clean, and a redial starts over, because the loss shrinks the congestion
  window below the flight still unacknowledged and `quinn-proto` holds the
  resend back while sending probes that carry handshake data the dialer can't
  read without the ServerHello. Since version 0.37 sets CTRL-4's default to
  512 KiB, even the largest credential keeps enough window after loss to
  resend the lost datagram and complete; §16 tests both the 512 KiB default
  recovery and the bounded deadline fallback when `initial_window_bytes` is
  unset. Where the small-window threshold sits was measured once in the
  simulator and is not pinned by a test: a listener credential of 2,793 bytes
  recovered and one of 3,193 bytes did not. This predates version 0.34: under
  version 0.31 a node could already authenticate with a credential of 7,185
  bytes.

  A discovery record is a separate case, and a harder one. It carries an
  Ed25519 signature and an ML-DSA-65 signature with the ML-DSA-65 key in
  full (ID-7), and this release's readers refuse a record whose list has
  both entries and whose ML-DSA-65 key or signature is missing or wrong.
  The key and the signature take 5,269 bytes of the 7,896 that a record's
  extension area has beside the largest fields. The peer message
  regulation spec sets that cap and gives the reasons for its size. Three
  things follow for a later release, and they hold for as long as nodes of
  this release are to read its records:
  - every record whose list has an ML-DSA-65 entry carries the ML-DSA-65
    key and a valid signature by it, as its last two extensions. A node
    that retires the key in its credential as a fingerprint (ID-12) keeps
    its `NodeId` and can no longer sign such a record, so nodes of this
    release refuse its records and disconnect the peer that relays one.
    A node that drops the entry from its list has a new `NodeId`, and
    nodes of this release drop its records without penalty (ID-11);
  - a second post-quantum record signature does not fit beside the first.
    New record contents go before the type-1 extension, where both
    signatures cover them, and 2,627 bytes are left there beside the
    largest fields. An ML-DSA-87 key and signature need 7,227 and an
    SLH-DSA-128s pair 7,896, so carrying either with the ML-DSA-65 pair
    needs 12,496 or 13,165 bytes of room. Replacing a broken ML-DSA-65 in
    records is therefore a hard break (COMPAT-8): a larger body cap, which
    nodes of this release refuse, or a list without the ML-DSA-65 entry,
    which they drop;
  - the record keeps its Ed25519 signature.

  Version 0.32 kept the room free so that a later release could choose
  the scheme and when to require it. This release spends that choice on
  ML-DSA-65.

## 14. Security

- **SEC-1.** The TLS and key code MUST pass these known-answer tests:
  - RFC 8032 vectors;
  - small-order and non-canonical public keys refused (ID-1);
  - no signature verifying under a mixed-order key (ID-6);
  - small-order `R` points, `R` points with a torsion component, and
    non-canonical `S` scalars refused (ID-6);
  - honest keys and signatures accepted;
  - a subset of Project Wycheproof's ML-KEM-1024 vectors for key
    generation, encapsulation and decapsulation, including encapsulation
    keys that fail the modulus check (TLS-9).
- **SEC-2.** These handshakes MUST fail:
  - a dial that names a `NodeId` and reaches a server that doesn't prove it
    is that node (TLS-7): no prefix of its credential's key list hashes
    to the ID, or that prefix leaves out a key the handshake is signed
    with. A list of the credential's entries that skips one is not a
    prefix;
  - a credential with more than 32 entries or longer than 10,385 bytes
    (ID-8, ID-12), in either direction;
  - a credential that gives a signing key as its fingerprint (ID-12), in
    either direction;
  - a client without a key;
  - TLS 1.2;
  - an X.509 certificate instead of a raw public key;
  - any signature scheme other than the Ed25519 + ML-DSA-65 composite
    (`0xFE65`, TLS-4), including standalone Ed25519 and the `p2p-v2/4`
    composite `0xFE44`;
  - an X25519MLKEM1024 key share of the wrong length, or one whose ML-KEM
    key fails the modulus check (TLS-9).
- **SEC-3.** For a refused or ignored IP, no `Connecting` may exist. A test
  asserts that `quinn-proto` created no connection state.
- **SEC-4.** A flood of Initials that never complete MUST stay bounded by
  `max_incoming`, `incoming_buffer_total_bytes` and `handshake_timeout_secs`.
  The test MUST report RSS growth at 10,000 Initials per second, both at
  today's values and with every limit in §9.1 set. That measurement decides
  whether a later release tightens the defaults (§9.1).
- **SEC-6.** No early data reaches `quinn-proto` buffers (TLS-10).
- **SEC-8.** A change to `tls/`, `key.rs`, a DEP-7 `unsafe` item, `ADM-*` or
  `PATH-*` needs approval from both transport owners (PLAN §9). An AI-assisted
  review counts as one reviewer at most.

## 14a. Platforms

- **PLAT-1.** `zakura-quic` MUST build and pass its tests on Linux x86_64,
  Linux aarch64 and macOS aarch64 in CI. macOS is a supported platform for
  native nodes.
- **PLAT-2.** Linux-only features (the SOCK-7 kernel drop counter and the
  SOCK-13 fast path) MUST compile out on other platforms. Their metrics are
  absent there.

## 15. quinn-proto dependency policy

- **QP-1.** The transport owners MUST watch RustSec and Quinn's GitHub security
  advisories for `quinn-proto`.
- **QP-2.** When an advisory's fix ships, the workspace MUST move to the fixed
  patch release within a week.
- **QP-3.** Each `quinn-proto` bump MUST add a cargo-vet delta audit from the
  previous audited version.
- **QP-4.** Zakura MUST NOT fork `quinn-proto` (DEP-4). A fix Zakura needs goes
  upstream, or Zakura works around it in `zakura-quic`.

## 16. Conformance tests

| Test | Covers |
| --- | --- |
| `cargo tree` denylist in CI | DEP-1 |
| `unsafe` appears only in the DEP-7 items | DEP-7 |
| Identity known-answer and key-file round trip | ID-1–ID-7, SEC-1 |
| Key list round trip, each ID-8 refusal, byte-for-byte re-encoding of an unknown entry, and node-ID known answers | ID-8–ID-11 |
| TLS refusal matrix | TLS-1–TLS-8, SEC-2 |
| An admitted header-sync stream runs at its declared priority; BPv1 control outranks BPv1 data, which outranks header sync, which outranks block sync and tx relay | CTRL-40 |
| Transport-profile snapshot: the transport, endpoint and server configs match a field-by-field snapshot; the congestion controller follows the config; the TLS configs refuse early data, tickets and SNI | WIRE-5–WIRE-10, WIRE-14, ADM-5, CTRL-3, TLS-10, TLS-11 |
| Buffer read-back and clamp warning: bind under a lowered `rmem_max` in a user namespace | SOCK-3–SOCK-5 |
| Busy-socket loopback run: zero `lost_packets` caused by the sender, bidirectional, 64 MiB | SOCK-6, G7 |
| `/proc/net/udp` drop counter with a deliberately slow receiver | SOCK-7 |
| A changed interface list notifies connections once, each connection moves to a fresh remote connection ID, and an open connection keeps working | SOCK-12 |
| Control-message round trip, and every truncated or lying control message parses to nothing | SOCK-13 |
| One Linux receive call returns every queued datagram, each in its own buffer with its sender; the default batch calls `try_recv` once per buffer and fails only on the first receive | SOCK-13 |
| A segmented send that fails with `EIO` goes out again one datagram at a time with the batch's addresses; three such failures in a row turn GSO off, and a success in between resets the count; a retry the socket blocks before any datagram left returns `WouldBlock` | SOCK-6, SOCK-13 |
| Loopback transfer through the SOCK-13 fast path beats the plain path on the same host | SOCK-13 |
| An endpoint on injected sockets binds, completes a handshake, rebinds and shuts down without opening an OS socket or starting the kernel drop poller, the GSO probe or the interface watcher | SOCK-3–SOCK-5, SOCK-7, SOCK-9, SOCK-13 |
| `bind` keeps the secure inputs: each socket's endpoint config has no seed and the production keys, the TLS provider is ring's with X25519MLKEM1024 as its only key-exchange group, and the dependency graph excludes the deterministic test provider. A `bind_with` handshake uses every injected input, and an injected provider keeps ring's cipher suites | API-2, TLS-9, ADM-10 |
| ML-KEM-1024 gives a subset of Project Wycheproof's known answers for key generation, encapsulation and decapsulation; it refuses a key that fails the modulus check and a share of another length before drawing randomness; an altered ciphertext gives an unrelated secret | TLS-9, SEC-1 |
| X25519MLKEM1024's shares and secret are the ML-KEM part then the X25519 part, checked in each role against `libcrux-ml-kem` and `curve25519-dalek` used directly; fed the shares an independent implementation (RustCrypto `ml-kem` and graviola's X25519) recorded, it gives back the shares and secrets that implementation recorded, in both roles; a bad half or a failed random source fails the exchange | TLS-9 |
| A production listener refuses a handshake whose hybrid share is one byte short or carries an ML-KEM key that fails the modulus check | TLS-9, SEC-2 |
| A peer that offers only classical groups is refused in either direction, and two production endpoints agree on the hybrid | TLS-9 |
| A credential with an unknown long key derives the same ID on both ends; a bare Ed25519 SubjectPublicKeyInfo, a credential whose ID isn't the dialed one, and a client presenting a credential it can't sign for are refused | TLS-3, TLS-4, TLS-7, TLS-8, ID-12 |
| A dial to the ID a node had before it added a key connects, and reports the dialed ID and the node's ID now; a node's dial to its own earlier ID is refused as a self-dial; a dial to an ID whose list leaves out a signing key is refused; a node's public keys beside another party's key pass the ID check and fail the signature; a key list contains exactly its prefixes that keep the required tags, checked against every list of the entries of each list of 1 to 6 entries and every set of required tags, and on a 32-entry list against each prefix with one entry dropped, swapped or changed | TLS-7, TLS-8, API-4, DIAL-1 |
| A list of a credential's entries that keeps both signing keys and skips an entry, which version 0.31 accepted, is refused: by the key list, by the verifier in a whole TLS handshake, and on a QUIC dial to a node with 32 entries, which answers each of its 31 prefix IDs from its two signing keys on. The check hashes fewer lists than the list has entries | TLS-7, SEC-2 |
| A key list and a credential hold 32 entries and refuse 33; a credential of exactly 10,385 bytes decodes, with 5 entries and with 32, and one byte more is refused when built, when decoded and in a whole TLS handshake; the dialer's verifier and the listener's each read a credential of 32 entries and one of 10,385 bytes, and refuse 33 entries and 10,386 bytes as a bad encoding | ID-8, ID-12, SEC-2 |
| A connection reports, in both directions, the earlier IDs its peer proved: for the largest credential, its 30 shorter prefixes from the two signing keys on, shortest first, each of which a dial also reaches, and neither a list that leaves a signing key out nor one that skips an entry; a credential proves to a dialer exactly the IDs it reports, and none when a signing key is a fingerprint | TLS-7, TLS-8, API-4 |
| A fingerprint-only entry gives the node ID of the full key, holds no key, and round-trips byte for byte under a known and an unknown tag; a marked Ed25519 entry and a marked entry that isn't 32 bytes are refused; both verifiers refuse a credential whose ML-DSA-65 key is a fingerprint | ID-12, TLS-4 |
| The largest credential a node can authenticate with, 32 entries in 10,385 bytes, completes a handshake in both directions on loopback, and in the simulator when every burst of datagrams arrives in reverse, in two round trips where the listener's flight passes the padded allowance. With 128 bytes standing in for the transport parameters, its flights are 14,035 bytes from the listener and 13,864 from the dialer, inside the 16 KiB `quinn-proto` buffers | ID-12, DIAL-8 |
| When the datagram that starts the listener's ServerHello is lost, a dial to a listener with this release's credential or the largest credential recovers and completes at the 512 KiB default initial window, and a dial to a listener with the largest credential and `initial_window_bytes` unset (`None`) fails at the handshake deadline, with both connections released and a bounded number of bytes sent | ID-12, CTRL-4, ADM-6, COMPAT-13 |
| A dial to a node's earlier ID registers the node once under its ID now, with the connection slot under that ID; a second such dial to a registered node ends before its control handshake and neither end's registered connection changes; an attempt follows the moved node's registration, a bootstrap supervisor and a dial round leave a registered moved node alone, and both of its book entries are credited | DIAL-9 |
| A gateway named by its earlier ID fills its held place under its new ID with the ordinary slots full, on a dial and on a call in, and takes it again after a restart under either ID; a node that didn't prove the gateway's ID gets no place and no slot above the ordinary limit; two connected nodes that answer for one gateway hold no place, in either order, and the second is refused while that would pass the ordinary limit, on a call in and on a dial, also when it fills a place of its own; a node two gateways name fills one place; a registration carries its proven earlier IDs to the peer registry in both directions, and a pin by an earlier ID counts as connected with its address exempt | DIAL-9, DIAL-10 |
| A composite signature verifies only whole: a tampered Ed25519 or ML-DSA half, a truncated signature, another node's key in either half, a credential without an ML-DSA-65 key, and one whose tag-3 entry isn't 1,952 bytes are refused; the ML-DSA seed derivation has a known answer | TLS-4, ID-11, ID-12, ID-13 |
| ML-DSA-65 key generation, signing and verification give a subset of Project Wycheproof's and NIST ACVP's known answers, each under its own context: seeded keys and deterministic and hedged signatures match, and a 256-byte context, wrong-length keys and signatures, a flipped commitment hash, a bad hint encoding and an out-of-bound response are refused | TLS-4, ID-13 |
| Signatures that RustCrypto `ml-dsa` 0.1.2 made under the TLS-4 context, recorded offline, are reproduced byte for byte and verify, and its public key for the same seed matches | TLS-4, ID-13 |
| Signatures that RustCrypto `ml-dsa` 0.1.2 made under the record context, recorded offline, are reproduced byte for byte and verify as record signatures; a handshake's ML-DSA-65 half and a record signature over the same bytes each fail in the other's place; a record signature is refused with a list that has no ML-DSA-65 entry, with another node's key and its own valid signature, and with a key or signature of another length | ID-7, ID-12, ID-13 |
| The published record known answer: a fixed seed, record fields and randomness give the recorded record byte for byte, which decodes and verifies. The known answer was made without the Zakura crates, with Python's `cryptography` and `hashlib` and RustCrypto `ml-dsa` | ID-7, ID-9, ID-12, ID-13 |
| A record is refused, each as its own case, without its key, without its signature, with a key the list doesn't name, with another node's key and that node's valid signature over the record, with a signature from another record of its author, with one flipped byte in the key, in the signature and in each kind of signed byte, with a repeated key or signature extension, with the two out of order or not last, with a wrong length, and with an extension that runs past the area. Unknown extensions are kept, relayed byte for byte and covered by both signatures. `Hello`, `Peers`, the book file and a static record each refuse a record signed with Ed25519 alone, and a record whose list has no ML-DSA-65 entry is dropped without a disconnect | ID-7, ID-11, COMPAT-10 |
| The published composite known answer: a fixed seed, message and randomness give the recorded Ed25519 key, ML-DSA-65 key, node ID and composite signature, which verifies. The known answer was made without this crate, with Python's `cryptography` and `hashlib` and RustCrypto `ml-dsa` | TLS-4, ID-9, ID-12, ID-13 |
| In a simulated handshake the dialer's first flight is 3,600 bytes; the listener's first flight is larger than three times the 2,400-byte hello but within three times 3,600, and the dialer completes on it alone, in one round trip | TLS-4, TLS-9, ADM-1, DIAL-8 |
| When only the two hello datagrams have arrived, the listener starts its reply and sends at most 7,200 bytes. Delivering the padding releases the rest of the reply. | ADM-1, DIAL-8 |
| In a simulated handshake whose first send finds the dialer's send buffer full, the dialer still sends three 1,200-byte Initial datagrams and completes in one round trip | DIAL-8 |
| The seeded X25519MLKEM1024 completes against the production group in both roles and replays its shares for the same seed and node | TLS-9, API-2 |
| A dialer that offers X25519MLKEM1024 sends its hello as two 1,200-byte Initial datagrams and pads it with a third (DIAL-8). A refused dial is decided and answered once per datagram, and a retried one decided once per datagram. A hello refused at its first datagram and accepted at its second keeps its charge and holds a pending handshake until the deadline. A one-datagram hello, which only a dialer with classical groups alone sends, is refused at its first datagram and cancelled, and leaves no other attempt behind past the handshake deadline; a hello with no ALPN in common, which spans two, fails as a handshake | ADM-1, ADM-3, ADM-7, API-3 |
| On the deterministic scheduler, with no tokio runtime, two `bind_with` endpoints with the same seeded inputs, plan and UTC origin send byte-identical datagrams through a Retry handshake and an echoed stream, in one process and in fresh processes. Leaving out any seeded input, or changing the seed or the UTC origin, changes the bytes, and host time doesn't | API-2, TLS-9, ADM-10, DEP-2 |
| Cancelled reads lose no data; cancelled writes keep their order; concurrent streams keep their data apart; a transfer larger than the receive window completes; a header read leaves the rest of a larger body in `quinn-proto`; a 64 KiB run of small frames comes from one request | DRV-4–DRV-6 |
| Dropping the last `Conn` closes the connection | DRV-7 |
| GRO segments don't share an allocation | DRV-3 |
| A stopped stream returns its credit; a cancelled `accept_bi` hands its stream to the next call | DRV-9, DRV-10 |
| `SendStream::stopped` resolves with the peer's code when the peer stops the stream, and with the close reason when the connection closes | API-5, DRV-9 |
| Raising the stream limit admits a blocked opener; the load snapshot reports delivered bytes, open streams and the path; the final sample names the local close cause | API-9, OBS-3 |
| A shrink below granted credit becomes debt that reads repay before a new grant (pins `quinn-proto`); a greedy sender's delivered minus released bytes never exceed the window under random holds, reads and releases; releasing a hold unblocks a sender stuck on `DATA_BLOCKED`; per-frame releases send no MAX_DATA until the grows reach an eighth of the window or the 10 ms timer, and a shrink or a new limit applies at once | API-10 |
| Admission ordering, refuse, ignore, retry, timeout | ADM-1–ADM-7, SEC-3, SEC-4 |
| Inbound connections and handshakes stop at their share while dials still get the reserved quarter | ADM-3 |
| The endpoint counts pending handshakes under the acceptor's `pending_group` | ADM-1, ADM-7, API-3 |
| Zakura's admission host folds transition encodings and cuts global IPv6 to /64; every address in a /64 shares the per-IP cap, handshake share and dial reservation, and a redial from another address in it is a same-IP duplicate | ADM-3 |
| `Acceptor::handle` runs while the attempt still counts as pending | ADM-7 |
| Peers that fill a stream, get rejected and reconnect stay within the inbound cap and the closing allowance, and every slot frees once they stop | ADM-12, ADM-13 |
| Inbound connections can't take the dial reserve; a dial at the cap fails with `ConnectionLimit`; a multi-address dial without a slot for every address fails before contacting the peer | ADM-12 |
| A full transport reports no dial capacity while connection slots remain; supervised redials retry local limits without counting them | ADM-12 |
| Silent multi-address discovery dials leave room for an inbound peer; concurrent reservations stay below their ceiling; small or zero discovery ceilings are handled without sending a forbidden attempt | ADM-12 |
| Inbound connections stop at their own cap and count until they close, even when the acceptor closes them right after TLS; with inbound at its cap, discovery reaches the reserve and a maintained dial still fits it | ADM-12 |
| Endpoint startup refuses a remote bootstrap identity whose dial would make more address attempts than the dial reserve, at the defaults and at small caps; the attempt count skips families with no socket and folds IPv4-mapped duplicates | ADM-12, DIAL-2 |
| Racing inbound claims and closes never let discovery take the slot it leaves for inbound | ADM-12 |
| Zakura's dial reserve fits one full address record and leaves discovery the whole outbound share with inbound at both of its shares | ADM-3, ADM-12 |
| Cancelling discovery before or after its second address attempt starts returns all slots, sends no packet to an unstarted address, and lets a subsequent whole dial reserve capacity | ADM-12, ADM-13 |
| Closing stops every receive half that may buffer data, unaccepted streams included, and resets every send half that may hold unacknowledged data | ADM-13 |
| Entering the closing allowance drops and refunds the datagrams queued while live | ADM-13 |
| Behind a relay that makes three PTOs last seconds, a draining connection leaves the live count so a new inbound peer connects, and with the allowance full it drops its state at once | ADM-13 |
| Happy-eyeballs dial with mixed v4/v6 addresses and one black-holed address | DIAL-1–DIAL-6 |
| A relay that rebinds like a NAT: migration to a banned IP closes the connection at once, a ban that lands after the move closes it at the next sample, and migration to another IP keeps it with the admitted IP unchanged | PATH-3, PATH-4 |
| Config round trip, defaults, range errors, removed keys, `nat_traversal` error | CTRL-0–CTRL-24, CTRL-41, CTRL-42 |
| With an unsent low watermark, `quinn-proto` takes the congestion window plus the watermark of a large write, and more once ACKs free room; writers blocked on the send window resume highest priority first | CTRL-40, CTRL-42 |
| Congestion controller is Zakura's CUBIC when unset | CTRL-3 |
| CUBIC: an idle gap or sparse sends that drain between them leave the epoch unchanged; one ACK grows the window by at most one datagram and one round trip by at most half; the window regrows past its last maximum without loss; losses respect `min_window_bytes` and persistent congestion drops below it | CTRL-3, CTRL-41 |
| Initial congestion window defaults to 512 KiB for Cubic and NewReno, obeys explicit overrides, and keeps `quinn-proto`'s default when `None` | CTRL-4 |
| Stats report the controller, driver and socket counters | OBS-4, OBS-12 |
| Metrics presence and no per-peer labels | OBS-1, OBS-2 |
| Each side of a loopback handshake, on its own thread and recorder, counts one `X25519MLKEM1024` key exchange and one `ed25519_mldsa65` signature and no other group or scheme; the hybrid's label is its own name, since rustls has none for a private-use group, and X25519's is rustls' name | OBS-1, TLS-4, TLS-9 |
| Shutdown order and the 3 s bound; drop without `shutdown` frees the port | API-7 |
| The focused `zakura-network` tests and the full workspace suite with Iroh deleted | No regression |
| Fleet throughput: one 1 GiB transfer and 64 concurrent streams match or beat the noq build in throughput, at no more CPU per GB | G7, PLAN §8 |
| Netem matrix (PLAN §7.3): the swap branch matches or beats the current release in every cell beyond noise | PLAN §7.4 |
| Dual-stack node falls back to legacy against the other ALPN, and when its native dial can't connect | COMPAT-7 |

## 17. Feature priority

Every requirement above is P0 except these:

- **P1** (after the default flips, each gated by a measurement): changing the
  CTRL-3 default, CTRL-9 and CTRL-40. The keys and
  their mappings ship in P0; only their use waits for the measurement.
- **P2** (on demand only): several `SO_REUSEPORT` sockets, rebinding a socket
  on a network change (SOCK-12 only notifies connections), multipath, BBR,
  ECN, hole punching and Noise (COMPAT-5).

# Spec: `zakura-quic` transport

Status: draft for review, 2026-12-24. Version 0.52.
This document is authoritative for the `zakura-quic` crate, its configuration,
its wire behavior and its `quinn-proto` dependency policy.
[Decision 0003](../decisions/zakura/0003-zakura-quic-transport.md) records the
decision. "PLAN" and "DESIGN" below name the planning notes that hold the
evidence and step order; they live outside this repository.

Version 0.2 matches the first implementation (zakura draft PR). It changes
DEP-6, SOCK-1, WIRE-9, ADM-1, ADM-3, PATH-3, OBS-3, API-2, API-3, API-6 and
API-7; §17a lists each change. Version 0.3 answers the V12 audit of that
implementation. It changes SOCK-11, ADM-3, PATH-2, DIAL-4, DIAL-5, CTRL-17,
CTRL-22 and API-7; §17b lists each change. Version 0.4 adds SOCK-12; §17c
explains it. Version 0.6 moves the crate from the noq fork to upstream
`quinn-proto` with a Zakura-owned driver and drops Iroh compatibility; §17d
lists each change. Version 0.5 was the draft in #1296. This version doesn't
include it. Version 0.7 removes qlog output (CTRL-25); §17e explains it.
Version 0.8 adds CTRL-26, which ties the connection count to a memory budget;
§17f explains it. Version 0.9 adds ADM-12, a transport cap on live QUIC
connections, and ADM-13, which releases a closed connection's stream buffers
and gives closed connections their own allowance, and makes CTRL-26 fund
both; §17g lists each change. Version 0.10 limits discovery dials below
inbound refusal while keeping the full dial reserve for maintained connections;
§17h explains it. Version 0.11 adds the socket seam: a socket factory binds
every socket, so a simulation can inject sockets that never reach the OS. It
changes SOCK-3 to SOCK-5, SOCK-7, SOCK-9 and SOCK-13, and adds a §16 row;
§17i lists each change. Version 0.12 adds `bind_with`, which takes the socket
factory and the endpoint inputs, so a simulation can replay a handshake byte
for byte. It changes API-2, TLS-9 and ADM-10, and adds a §16 row; §17j lists
each change. Version 0.13 adds `zakura-rt` to DEP-2, so the driver's clocks
come from the runtime a simulation controls; §17k explains it. Version 0.14
adds the §16 row for byte-identical replay; §17l explains it. Version 0.15
adds API-10, credit holds, and lets CTRL-6 sit below CTRL-5; §17m lists each
change. Version 0.16 adds `SendStream::stopped` to API-5 and DRV-9; §17n
explains it. Version 0.17 moves Ed25519 signing and the ID-6 equation from
`ed25519-zebra` to `ring`; §17o explains it. Version 0.18 keeps a quarter of
Zakura's connection and control-handshake caps for outbound work (ADM-3);
§17p explains it. Version 0.19 lets the acceptor group pending handshakes by
source and has Zakura count each global IPv6 /64 as one IP; it changes ADM-1,
ADM-3, ADM-7 and API-3, and adds §16 rows; §17q lists each change. Version
0.20 gives inbound connections their own transport cap and sizes Zakura's
dial reserve for one full address record, so discovery keeps the outbound
share when inbound is full (ADM-12); §17r explains it. Version 0.21 adds a
per-address handshake cadence with one ledger per source validation state,
returns admission charges through two new acceptor hooks, reports a
connection's source validation, and caps a closed connection's drain at
`SHUTDOWN_DRAIN`; it changes ADM-3, ADM-13, API-3 and API-4, and §17s lists
each change. Version 0.22 adds a node-wide handshake cadence, keeps admission
charges once TLS starts, and reports when the endpoint admitted a
connection; it changes ADM-3 and API-4, and §17t lists each change. Version
0.23 offers the hybrid key-exchange group X25519MLKEM768 ahead of ring's
groups, so recorded traffic between two upgraded nodes stays secret from a
later quantum computer; it changes DEP-2, TLS-9, ADM-1, API-3, SEC-1, SEC-2
and the OBS-1 outcome counters, and adds §16 rows; §17u lists each change.
Version 0.24 names the Ed25519 public key `NodeKey`, apart from the `NodeId`
that holds it. It updates ID-1, TLS-6 through TLS-8, API-1 and API-4. See
§17v. Version 0.25 derives the node ID from the key list in
the credential a peer proves in TLS and requires the hybrid key exchange;
it adds ID-8 to ID-12, changes ID-1, ID-2, ID-4, ID-7, TLS-3, TLS-4, TLS-7
to TLS-9, ADM-9, WIRE-2, API-1, API-4, CTRL-26 and §13, and §17w lists each
change. Version 0.26 signs every handshake with a composite of Ed25519 and
ML-DSA-44; it adds ID-13, changes DEP-2, ID-8, ID-11, ID-12, TLS-4, API-1
and §16, and §17x lists each change. Version 0.27 counts the key exchanges
a node completes by group and the handshake signatures it verifies by
scheme; it changes OBS-1, OBS-2 and §16, and §17y lists each change.
Version 0.28 checks the composite's ML-DSA-44 half against published
known answers and publishes one for the whole composite; it changes TLS-4
and §16, and §17z lists each change. Version 0.29 moves the key exchange
to ML-KEM-1024 (NIST security category 5) and the signature to ML-DSA-65
(category 3), which changes every node ID again and the ALPN to
`p2p-v2/5`; it changes DEP-2, ID-8, ID-11, ID-12, ID-13, TLS-4, TLS-9,
ADM-1, OBS-1, API-1, §13, SEC-1, SEC-2 and §16, and §17aa lists each change.
Version 0.30 has the dialer pad its first flight with a third Initial
datagram, so the listener's post-quantum flight fits QUIC's
anti-amplification allowance and a dial completes in one round trip again;
it adds DIAL-8, changes ADM-1, API-3 and §16, and §17ab lists each change.
Version 0.31 keeps a node reachable by its earlier node ID after it adds a
key, and lets a credential carry a key as its fingerprint alone, so a later
signature scheme doesn't change every node ID twice; it adds DIAL-9 and
COMPAT-13, changes DIAL-1, ID-9, ID-12, TLS-4, TLS-7, TLS-8, API-1, API-4,
SEC-2 and §16, and §17ac lists each change.
Version 0.32 keeps room in a discovery record for a second, post-quantum
signature, so a later release can add one without a break; it changes
CTRL-26 and COMPAT-13, and §17ad lists each change.
Version 0.33 has a connection report the earlier node IDs its peer
proved, in both directions, so a pinned peer entry and a mining gateway's
held place follow a node that adds a key; it adds DIAL-10, changes TLS-8,
DIAL-9, COMPAT-13, API-1, API-4 and §16, and §17ae lists each change.
Version 0.34 lets a key list hold 32 entries, not 4, and accepts a dial to
an earlier node ID only when that ID names a prefix of the node's key list,
so the check costs one hash per entry; it changes ID-8, ID-9, ID-12, TLS-7,
DIAL-1, CTRL-26, COMPAT-13, SEC-2 and §16, and §17af lists each change.
Version 0.35 signs every discovery record with ML-DSA-65 as well as
Ed25519, in that room, and requires both signatures of every record; it
changes ID-7, ID-8, ID-11, ID-13, API-1, COMPAT-10, COMPAT-13 and §16, and
§17ag lists each change.
Version 0.36 counts BPv1's receive shares in the default connection cost,
because BPv1 now runs by default on v2 stacks, and raises the default
`peer_memory_budget_bytes` to 18 GiB; it changes CTRL-26, and §17ah lists
the change.
Version 0.37 sets the default initial congestion window to 512 KiB so short
BPv1 part bursts are not stalled by CUBIC's application-limited window growth
on fresh connections; it changes CTRL-4, COMPAT-13 and §16, and §17ai lists
each change.
Version 0.38 counts block sync's larger `Status` capacity in the default
connection cost; it changes CTRL-26, and §17aj lists the change.
Version 0.39 replaces `quinn-proto`'s CUBIC with a Zakura-owned RFC 9438
controller whose congestion-avoidance epoch skips idle time, so the first
burst after an idle gap no longer doubles the window each round trip, and adds
an optional loss floor for the window; it changes CTRL-3 and §16, adds CTRL-41,
and §17ak lists each change.
Version 0.40 has `zakura-network` set each service stream's priority, so BPv1
goes ahead of bulk transfer queued on the same connection; it changes CTRL-40,
API-5 and §16, and §17al lists each change.
Version 0.41 batches small receive-window grows, so a reader that releases a
credit hold per frame no longer costs the peer a MAX_DATA packet per frame; it
changes API-10 and §16, and §17am lists each change.
Version 0.42 retries a segmented batch one datagram at a time after `EIO`
and turns GSO off only after three such failures in a row; it changes
SOCK-13, OBS-1 and §16, and §17an lists each change.
Version 0.43 receives up to 32 datagrams per system call on Linux with
`recvmmsg`, and lets one endpoint wakeup route 64; it changes DEP-7,
SOCK-13, DRV-8, OBS-1 and §16, and §17ao lists each change.
Version 0.44 raises the stream read-ahead from 4 KiB to 64 KiB, so a run of
small frames costs one request to the connection task; it changes DRV-6,
API-10, CTRL-26 and §16, and §17ap lists each change.
Version 0.45 adds an optional unsent-bytes gate, which keeps at most a low
watermark of stream data waiting unsent in `quinn-proto`, and resumes writers
blocked on the send window by priority; it changes CTRL-7, CTRL-40, CTRL-42
and §16, and §17aq lists each change.
Version 0.46 drops the legacy gossip and legacy request stream kinds, so the
default connection cost leaves out their receive shares, and lowers the
default `peer_memory_budget_bytes` to 16 GiB; it changes CTRL-26, and §17ar
lists the change.
Version 0.47 keeps the legacy connection when a dual-stack upgrade's native
dial never completes, as when a firewall drops UDP; it changes COMPAT-7,
ADM-12 and §16, and §17as lists each change.
Version 0.48 lets each stream raise its write-ahead from 64 KiB up to
256 KiB, lets connection tasks keep the current socket between sends, keeps
the datagrams a partial GSO fallback send leaves, and adds path packet counts
to `ConnLoad`; it changes DRV-4, SOCK-9, SOCK-13, OBS-1, API-5, API-9 and
§16, and §17at lists each change.
Version 0.49 replaces the per-connection memory budget with one node-wide
memory pool, in which receive credit follows requests and send windows
follow the congestion window; it changes ADM-12, CTRL-26, CTRL-42, §9.1,
API-9 and §16, and §17au lists each change.
Version 0.50 stops sending a waiting receive-window grow on a timer, so an
almost idle connection sends no MAX_DATA packets; it changes API-10 and §16,
and §17av lists each change.
Version 0.51 applies RFC 7661 to `cubic`, so rare losses no longer keep an
almost idle connection's congestion window small; it changes CTRL-3 and §16,
and §17aw lists each change.
Version 0.52 wakes the connection task 1 ms before the pacer's deadline, so a
paced message arrives sooner; it changes DRV-2, and §17ax lists the change.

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

- **ID-1.** `NodeKey` is a 32-byte compressed Ed25519 public key.
  Construction MUST reject bytes that:
  - don't decompress to a curve point;
  - aren't the canonical encoding of that point (the point must recompress to
    the same bytes);
  - encode a small-order point.

  An honest key (A = a·B) always passes. Construction accepts a mixed-order
  key (a point with a torsion component), because the torsion check costs a
  full scalar multiplication and Zakura decodes key lists on hot paths. ID-6
  refuses every signature under such a key, so it can never complete a
  handshake.

  `NodeId`, the name peers know a node by, is 32 opaque bytes: the hash of
  the node's key list (ID-9). Any 32 bytes construct a `NodeId`.
- **ID-2.** The text form of a `NodeId` and of a `NodeKey` is 64 lowercase
  hex characters. Parsing MUST accept upper- and lowercase hex. The two can't
  be told apart by their text. Zakura's peer entries name a node only by its
  `NodeId`: a `NodeKey` names one key of the node, and a dial must check the
  whole credential (TLS-7).
- **ID-3.** `NodeSecretKey` holds a 32-byte Ed25519 seed and shares the ML-DSA
  signing key (ID-13). It MUST zeroize the seed on drop. Its `Debug`, `Display`
  and `Serialize` output MUST NOT contain either secret. Ed25519 signing
  expands the seed into a `ring` key pair for each signature, and
  `ring` does not zeroize that expanded key when it drops.
- **ID-4.** The public key MUST derive from the seed per RFC 8032, so every
  existing key file yields the same `NodeKey` as on the Iroh backend.
- **ID-5.** The identity file stays `<network>.zakura-iroh-secret-key` under
  `network.identity_dir`, holding 64 hex characters. `zakura-quic` MUST read
  existing files. It MUST create missing files with mode `0600`.
- **ID-6.** Signature verification for the TLS handshake MUST:
  1. refuse a key `A` or a signature `R` that fails any ID-1 point check or
     has a torsion component, using `curve25519-dalek`;
  2. refuse a non-canonical `S`;
  3. verify the cofactorless equation with `ring`.

  With A and R in the prime-order subgroup, ZIP 215's cofactored equation and
  the cofactorless one agree. The accepted set is therefore a subset of
  `ed25519-dalek`'s `verify_strict`, which also accepts mixed-order keys.
- **ID-7.** Zakura's own wire formats encode a `NodeId` as 32 raw bytes. A
  discovery record, whose reader must verify its author offline, carries the
  author's encoded key list (ID-8) instead, and the reader derives the ID
  from it. The control hello and the legacy upgrade prelude carry the
  32-byte ID: TLS proves it (TLS-8).

  A record carries two signatures by its author, and a reader MUST accept
  it only when both verify, so forging a record takes a break of both
  schemes, as forging a handshake does (TLS-4):
  - an Ed25519 signature, after the body, over the record's signing domain
    `zakura-node-record-v1`, its format version and the whole body, checked
    under ID-6 with the list's Ed25519 key;
  - an ML-DSA-65 signature, in the body's extension area (COMPAT-10), with
    the author's ML-DSA-65 public key in full beside it. The list holds
    that key only as a fingerprint (ID-8), and the reader can ask the
    author for nothing.

  The key and the signature are the last two extensions of the area, in
  that order: type 1 with the 1,952-byte key, then type 2 with the
  3,309-byte signature. The ML-DSA-65 signature covers the signing domain,
  the format version and every body byte before the type-2 extension: the
  fields, every other extension and the key. It uses the FIPS 204 context
  `Zakura node record ML-DSA-65 v1`, which differs from the handshake's
  (TLS-4), so the node's one ML-DSA-65 key never makes a signature that
  verifies in the other place. It is hedged with 32 fresh random bytes. The
  Ed25519 signature covers the ML-DSA-65 signature too.

  A reader MUST refuse a record whose list has an ML-DSA-65 entry unless:
  - the extension area is whole extensions (`u16` type, `u16` length,
    value), with nothing left over;
  - types 1 and 2 each appear exactly once, as the last two, type 1 first,
    with exactly 1,952 and 3,309 bytes;
  - the fingerprint (ID-12) of the type-1 key equals the list's ML-DSA-65
    entry;
  - the signature verifies with that key.

  It treats a failure of any of these as it treats a bad Ed25519 signature.
  An extension of any other type is the author's to define: the reader
  keeps it byte for byte, relays it, and checks both signatures over it,
  wherever it sits before type 1 and however often its type repeats. The
  peer message regulation spec gives the byte layout, and
  `crates/zakura-network/src/zakura/discovery/record_signature/record_kat.json`
  gives a seed, record fields and hedging randomness with the record they
  produce.
- **ID-8.** A key list holds 1 to 32 entries. An entry is a `u16` tag and 32
  bytes. The encoding is the entry count as a `u8`, then each entry as its
  tag (little-endian) and its 32 bytes, so a list is 35 to 1,089 bytes. Tag 1
  is Ed25519 and its 32 bytes are a `NodeKey`. Any other nonzero tag's 32
  bytes are the fingerprint of the full key in the node's credential
  (ID-12); tag 3 is ML-DSA-65 (ID-13), and the rest are opaque to this
  release. Tag 2 was ML-DSA-44 in `p2p-v2/4`, and this release reads it as
  any other unknown tag. A discovery record carries the tag-3 key in full
  beside the list, and its reader checks that key against the entry (ID-7).
  Decoding MUST reject, and only reject:
  - a count of 0 or above 32;
  - a length other than 1 + 34 × count bytes;
  - a tag of 0, or a tag that doesn't exceed the one before it;
  - an Ed25519 entry that fails an ID-1 check.

  Tags strictly increase, so one set of keys has exactly one encoding.

  A node keeps the entry of every key it has ever added, a retired key as
  its fingerprint (ID-12), so 32 is the number of keys one node's line of
  IDs can hold over its lifetime. A node MUST add a key only under a tag
  above every tag its list already holds. The new entry is then the last
  one, and each list the node has had is a prefix of the list it has now,
  which is what TLS-7 accepts. A release that defines a tag for a new key
  therefore numbers it above every tag an earlier release defined, 1 to 3
  so far, and a node that passed a tag over can't add it later without
  becoming unreachable by its earlier IDs.
- **ID-9.** A node's `NodeId` is the BLAKE2b-256 hash of its encoded key
  list, personalised `Zakura_NodeId_v1`. The hash covers every entry,
  including those the reader can't interpret. A node that changes its list
  has a new `NodeId`. A node that only adds entries after its last one
  (ID-8) stays reachable by each ID it had: a dial to that ID accepts the
  longer list while the node signs with the keys the earlier ID names
  (TLS-7).
- **ID-10.** A reader MUST keep an entry whose tag it doesn't know: it
  includes the entry in the ID-9 hash and re-encodes it byte for byte. A
  later release can therefore add a key to a node's list, and this release
  still connects to that node and agrees on its `NodeId`.
- **ID-11.** A well-formed list that lacks an entry the reader needs is
  unverifiable, not malformed. The reader MUST drop a record it can't verify
  and MUST refuse a connection it can't authenticate, and it MUST NOT
  disconnect or penalise the peer that relayed the list, because a
  conformant relay passes on lists it can't read (ID-10). Every later release
  MUST keep this rule, or a newer node would punish older relays. This
  release authenticates a peer only by the composite of its Ed25519 and
  ML-DSA-65 keys (TLS-4), so it connects only to nodes whose credential
  holds both. It verifies a record by the same two keys (ID-7), so a
  record whose list lacks the Ed25519 entry or the ML-DSA-65 entry is
  unverifiable: the reader drops it before it checks any signature, and
  doesn't penalise its relay. Such a list names a node this release could
  not connect to either. A list that has both entries is this release's to
  verify in full, and a record of it without a valid ML-DSA-65 key and
  signature is forged, not unverifiable.
- **ID-12.** A node's credential holds its public keys in full, in the key
  list's tag order and under its count and tag rules (ID-8). The encoding is
  the entry count as a `u8`, then each entry as its tag (`u16`
  little-endian), its length (`u16` little-endian) and its bytes. An Ed25519
  entry is exactly 32 bytes and passes ID-1, an ML-DSA-65 entry (ID-13) is
  exactly 1,952 bytes, and any other entry is 1 to 2,592 bytes (an
  ML-DSA-87 public key, the largest NIST signature key), so this release
  keeps a larger key a later release adds as an unknown entry. The
  credential's key list maps each entry to 32 bytes: an Ed25519 key is its
  own entry, and any other key is its fingerprint, the BLAKE2b-256 hash of
  the tag (`u16` little-endian) followed by the key, personalised
  `Zakura_KeyFpr_v1`. A node's `NodeId` is the ID-9 hash of that list. So
  a discovery record stays small, the node ID still commits to every key,
  and a reader keeps an unknown key (ID-10) by its fingerprint.

  An encoded credential is at most 10,385 bytes, whatever its entry count,
  and a reader MUST refuse a longer one. The limit is the count byte and
  four entries of 2,592 bytes, which is what a credential could reach when
  a list held 4 entries. Version 0.34 raised the entry count and kept this
  limit, so a credential may hold 32 entries but only a few long keys in
  full: beside the Ed25519 and ML-DSA-65 keys, three keys of 2,592 bytes
  and one of 600, or 27 fingerprints and three keys of 7,408 bytes
  together. The limit stays because a credential travels whole in one
  handshake flight. A flight is the credential and about 3,650 bytes more
  (the composite signature, the Finished and the listener's extensions,
  whose size varies by a few bytes with the transport parameters), so
  about 14 KB at the limit. `quinn-proto` refuses handshake data that ends
  more than 16 KiB past what it has read in order. A flight inside 16 KiB
  therefore completes whatever the network reorders, and a larger one is
  refused when an early datagram is lost and a late one arrives. A
  credential of 10,385 bytes is the largest that authenticates, and it
  completes a handshake in both directions.

  An entry may carry its key's fingerprint in place of the key. The top bit
  of the entry's length marks it, the other 15 bits MUST be 32, and its 32
  bytes enter the key list unchanged, so the node's `NodeId` is the one the
  full key gives. A reader MUST refuse a marked entry of another length and
  a marked Ed25519 entry, whose key is its own fingerprint. A marked entry
  verifies nothing: a reader MUST NOT treat it as holding a key (TLS-4),
  whatever its tag, and keeps it byte for byte as it keeps an unknown key
  (ID-10). A node that no longer signs with a key sends the key's
  fingerprint this way and keeps its `NodeId`. No key reaches 32,768
  bytes, so the bit is free.
- **ID-13.** Tag 3 is ML-DSA-65 (FIPS 204, security category 3); its
  credential entry is the 1,952-byte public key. A node's ML-DSA-65 key
  pair is generated from the 32-byte seed that BLAKE2b-256 derives from its
  Ed25519 seed, used as the key and personalised `Zakura_MLDSA65v1`, over no
  data. One key file therefore yields both keys, and a node's credential is
  its Ed25519 key and its ML-DSA-65 key. Loading the identity derives the ML-DSA
  seed, generates the key pair once, and zeroizes the derived seed. Clones of
  the identity share the encoded signing key. Its bytes MUST be zeroized when
  the last owner drops it. Each signature, of a handshake (TLS-4) or of a
  discovery record (ID-7), uses the cached key and fresh hedging
  randomness. Library temporaries can remain unwiped. These include BLAKE2b
  state and output during derivation, and `libcrux-ml-dsa` state during key
  generation and signing.

## 4. TLS profile

The profile started as Iroh 1.1's. It now differs on the wire in the raw
public key, which is the node's credential (TLS-3), and the key-exchange
group (TLS-9). The code comes from
`iroh/src/tls{,/verifier,/resolver,/name,/misc}.rs` and `iroh-base/src/key.rs`
at fork tag `zakura-iroh-v1.1.0-rc.1`, and it keeps their MIT/Apache-2.0 notices.

- **TLS-1.** TLS 1.3 only. The client MUST NOT offer, and the server MUST NOT
  accept, TLS 1.2 or lower.
- **TLS-2.** Both sides MUST use RFC 7250 raw public keys. They MUST set
  `server_certificate_type` and `client_certificate_type` to `RawPublicKey`, and
  they MUST refuse X.509 certificates.
- **TLS-3.** The raw public key is the node's credential (ID-12) in a DER
  SubjectPublicKeyInfo: the algorithm is the object identifier
  `2.25.141156145174207769675414719167485054362` (the X.667 UUID arc for
  `6a31af47-5aa9-48c7-8ab9-d117edca0d9a`) with no parameters, and the BIT
  STRING holds the encoded credential with no unused bits. A verifier MUST
  refuse any other algorithm, a non-canonical DER encoding, trailing bytes,
  and a credential ID-12 refuses.
- **TLS-4.** The only signature scheme is the composite of Ed25519 and
  ML-DSA-65, private-use code point `0xFE65`. The signature is the Ed25519
  signature (64 bytes) followed by the ML-DSA-65 signature (3,309 bytes),
  both over the TLS message the scheme signs; the ML-DSA signature uses the
  FIPS 204 context `Zakura TLS 1.3 Ed25519+ML-DSA-65 v1` and is hedged with
  32 bytes from the endpoint's TLS random source. A verifier MUST refuse a
  signature of another length and MUST accept only when the Ed25519 half
  verifies under ID-6 with the credential's Ed25519 key and the ML-DSA-65
  half verifies with its ML-DSA-65 key. A credential without both keys in
  full, including one that gives its ML-DSA-65 key as a fingerprint
  (ID-12), can't be authenticated, so the handshake fails (ID-11). No other
  entry of the credential takes part in the check. The file
  `crates/zakura-quic/src/composite/ed25519_mldsa65_kat.json` gives a
  seed, message and hedging randomness with the composite signature and
  node ID they produce, so another implementation can check its signer
  against this one.
- **TLS-5.** Client authentication is mandatory. The server MUST abort a
  handshake without a client key.
- **TLS-6.** The client MUST NOT send SNI. It passes the dialed `NodeId` to
  its verifier in memory.
- **TLS-7.** The client verifier MUST abort unless the server proves it is
  the dialed node. It does when both hold:
  1. the dialed `NodeId` is the ID-9 hash of a prefix of the server's
     credential's key list (ID-12): its first k entries, in their order,
     for some k from 1 to the entry count. The whole list is the longest
     prefix, so a credential that derives the dialed ID passes;
  2. that prefix includes the entry of every key the handshake signature is
     checked with, and the credential holds each of those keys in full.
     The keys are those of the scheme the server signed with, not of every
     scheme the dialer offered. For the composite (TLS-4), the only scheme
     this release offers, they are the Ed25519 and ML-DSA-65 keys, so the
     verifier can apply the rule when it reads the credential.

  A node that adds a key to its credential therefore still answers a dial to
  the `NodeId` it had before, and a dialer that holds the earlier ID needs
  no new record to reach it. Rule 2 is what makes this safe. Anyone can
  present a node's public keys beside a key of their own, and such a
  credential passes rule 1 for that node's ID. The signature is then
  checked with the node's keys, which the presenter can't sign with. Without
  rule 2, a later scheme that signed with the added key would let its holder
  answer as the node.

  Only a prefix passes, not any list of the credential's entries, because
  a node adds each key after its last entry (ID-8), so the prefixes are
  the lists it has had. A list that skips an entry never named the node.
  The check hashes at most one list per entry, fewer than 32 on the
  longest credential and none when the dialed ID is the credential's own.
  Version 0.31 accepted any list of the entries in their order, which is
  one hash per subset of the entries that aren't signing keys: 4 at most
  on a 4-entry list, and 2^30 on a 32-entry one that an unauthenticated
  peer chooses.
- **TLS-8.** Each endpoint MUST derive the peer's `NodeId` from the
  credential the peer proved in the TLS handshake, through one derivation
  that the client verifier also uses: the ID-9 hash of the credential's key
  list (ID-12). `Conn::remote_id()` returns that ID, `Conn::remote_key_list()`
  the key list and `Conn::remote_key()` the Ed25519 key that signed. On a
  dial, `remote_id()` is the node's ID now, which differs from the dialed ID
  when the node has added keys (TLS-7); `Conn::dialed_id()` returns the
  dialed one. `Conn::remote_earlier_ids()` returns the other IDs the
  handshake proved, on a dial and on an accepted connection: each ID that
  TLS-7 would accept for this credential and the keys the peer signed with,
  apart from `remote_id()`. That is the ID of every shorter prefix of the
  credential's key list that keeps the signing keys, shortest first. A node
  adds keys only at the end of its list (ID-8), so these are the IDs it had,
  and only the holder of those keys can prove any of them. One enumeration
  of the credential's prefixes answers both the dial's check and this
  report, so they can't disagree. A credential holds 32 entries and the
  composite signs with two, so a handshake proves at most 30 earlier IDs.
- **TLS-9.** The crypto provider is rustls' `ring` provider with its default
  TLS 1.3 cipher suites, and its only key-exchange group is X25519MLKEM1024,
  private-use code point 0xFE24. No standard pairs X25519 with ML-KEM-1024
  (`draft-ietf-tls-ecdhe-mlkem` pairs it with P-384), so only Zakura nodes
  speak this group. A peer that offers only classical groups shares no
  group, and the handshake fails.
  - The group runs ring's X25519 and ML-KEM-1024 (FIPS 203, security
    category 5, from `libcrux-ml-kem`). Both secrets go into the session
    keys, so the keys stay secret while either algorithm holds.
  - Each share and the secret are the ML-KEM part followed by the X25519
    part, the layout `draft-ietf-tls-ecdhe-mlkem` fixes for X25519MLKEM768:
    1,568 + 32 bytes from the dialer, 1,568 + 32 bytes from the listener,
    and a 32 + 32 byte secret.
  - The listener MUST refuse a share of another length and an ML-KEM key
    that fails the FIPS 203 §7.2 modulus check. The dialer MUST refuse a
    share of another length. Either half failing fails the handshake.
  - The production dialer's ClientHello carries one key share, for
    X25519MLKEM1024. The X25519 public value is part of that hybrid share.

  `bind` uses this provider unchanged. An endpoint built with `bind_with`
  MAY replace the provider's random source and key-exchange groups, and
  nothing else.
- **TLS-10.** The server MUST refuse 0-RTT (`max_early_data_size = 0`). The
  client MUST NOT send 0-RTT data. Session tickets MAY be issued; they don't
  affect 1-RTT compatibility.
- **TLS-11.** All TLS code lives in `zakura-quic/src/tls/`. Nothing outside that
  module may build a rustls config. A later Noise backend plugs in at
  `quinn-proto`'s crypto traits under its own QUIC version (§13).

## 5. QUIC wire profile

- **WIRE-1.** QUIC version 1 (`0x00000001`), using `quinn-proto`'s version list.
- **WIRE-2.** Production ALPNs are `p2p-v2/N`, one for each Zakura protocol
  version N this release speaks natively, from
  `ZAKURA_PROTOCOL_VERSION_MIN_NATIVE` to `ZAKURA_PROTOCOL_VERSION_CURRENT`
  (both 5 in this release). A dialer MUST offer every supported ALPN, newest
  first. The server MUST offer ALPNs in the order the acceptor lists them, not
  sorted, and rustls picks the server's first ALPN that the client also
  offered. The negotiated ALPN fixes the connection's Zakura protocol version.
  A handshake that negotiates no shared ALPN MUST fail with TLS alert
  `no_application_protocol`.
- **WIRE-5.** `grease_quic_bit` MUST be `false`.
- **WIRE-6.** Datagrams MUST be off: `datagram_receive_buffer_size(None)` and
  `datagram_send_buffer_size(0)`. No `max_datagram_frame_size` parameter is sent.
- **WIRE-7.** Unidirectional streams MUST be off: `max_concurrent_uni_streams(0)`.
- **WIRE-8.** `max_concurrent_bidi_streams` equals the handshake config's
  `max_open_streams` (1,024 by default).
- **WIRE-9.** The `min_ack_delay` transport parameter is always sent with
  value 1,000 µs, as `quinn-proto` does. `ack_frequency = true` (CTRL-9) only
  lets this endpoint send ACK_FREQUENCY frames; it doesn't change the transport
  parameters.
- **WIRE-10.** Observed-address reports are neither sent nor requested.
- **WIRE-11.** The server MUST allow connection migration
  (`ServerConfig::migration(true)`). PATH-3 re-checks every new address.
- **WIRE-12.** The client MUST NOT enable `server_handshake_migration`. Zakura
  races separate handshakes instead (DIAL-3).
- **WIRE-13.** Any change to WIRE-1, WIRE-2, WIRE-5, WIRE-6, WIRE-7 or WIRE-14
  is a wire break. A wire break MUST bump the ALPN (COMPAT-4).
- **WIRE-14.** The server MUST NOT send NEW_TOKEN frames
  (`ValidationTokenConfig::sent(0)`). Without its `bloom` feature,
  `quinn-proto` can't detect token reuse, so it ignores received tokens anyway.
  Retry (ADM-2) still validates addresses.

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
  release it, so the new bind doesn't fail with `EADDRINUSE`. The endpoint
  task and each connection task keep a handle to the current socket between
  sends and drop it when the socket's generation changes. The last handle's
  drop closes the socket and then wakes the rebind. The rebind MUST wait for
  that wake-up, not for the handle count to reach zero, because the count
  reaches zero before the drop closes the socket. **Changed in 0.48.**
  Connection tasks drop what they would send while the rebind runs; `quinn-proto` counts it as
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
    `WouldBlock` ends the send with `WouldBlock`. The error names the bytes
    that already left, and the connection counts them as sent and keeps the
    rest of the transmit (SOCK-6). **Changed in 0.48.**
    Three segmented sends in a row that fail with `EIO` disable GSO on that
    socket for good; a segmented send that succeeds resets the count. Once
    GSO is off, a transmit that still carries a segment size, such as the
    rest of one the socket blocked part-way, goes out one datagram at a time
    without a segmented try.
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
  `quinn-proto` through `poll_timeout`. **Changed in 0.52.** The task wakes
  1 ms before a deadline that the pacer set, but no sooner than 0.5 ms from
  now.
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
  - A `SendStream` pipelines writes. A write returns once at most the
    stream's write-ahead of its data waits at the connection task for
    `quinn-proto`. The write-ahead is 64 KiB (`WRITE_AHEAD_BYTES`) unless
    `set_write_ahead` raises it, up to 256 KiB (`MAX_WRITE_AHEAD_BYTES`). An earlier write's failure surfaces on a later write.
    The bound decides when the caller resumes, not how much one call hands
    over: a blocked call's whole chunk waits at the task until the peer's
    flow control takes it. A peer that stops reading therefore pins each
    blocked writer's chunk plus the stream's write-ahead, so the application
    bounds chunk size and concurrent writers (V12 F-70). A write that returns
    counts as written to the application, so an application that bounds a
    peer's output or detects a stall by completed writes keeps the default.
    **Changed in 0.48.** `flush` waits until `quinn-proto` holds every write,
    so an application that funds written bytes keeps the funding until then.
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

Admission runs in two stages. Stage 1 runs on each `Incoming` before any crypto
work. Stage 2 runs after TLS proves the peer's credential, and so its `NodeId`, and
is today's Zakura logic.

- **ADM-1.** For every `Incoming`, the endpoint task MUST call
  `Acceptor::admit(&IncomingInfo)` before it calls `accept`. `IncomingInfo` holds:
  - `remote`, the canonical source address (SOCK-11);
  - `validated`, which is `Incoming::remote_address_validated()`;
  - `pending_total` and `pending_from_ip`, the handshakes in progress on the
    endpoint and from `remote`'s IP group, `Acceptor::pending_group(remote's
    IP)` (ADM-7).

  An `Incoming` is one Initial datagram that belongs to no connection the
  endpoint holds. A dialer that offers X25519MLKEM1024 (TLS-9) sends a hello
  that spans two Initial datagrams, then a padding datagram (DIAL-8). After
  `Accept` the later two join the connection. After any other outcome each
  is another `Incoming`: `admit` runs again, and a retried or refused dialer
  gets another answer, which it discards. The endpoint remembers no answered
  attempt, so it doesn't suppress the later answers, and the outcome
  counters (OBS-1) and the acceptor's own count each decision, so such a
  dial counts three times. If the outcome changes to `Accept` after the
  first datagram, a later datagram alone starts the connection: it keeps its
  admission charge (API-3) and holds a pending handshake until
  `handshake_timeout_secs`, as any unfinished hello does.

  Until the client's address is validated, the listener MUST limit its UDP
  payload bytes sent to three times the bytes received from that address
  for the connection (RFC 9000 §8.1). The driver holds any complete datagram
  that would exceed the remaining allowance. More bytes from the same
  address add credit. A validated Retry token or a successfully decrypted
  Handshake packet from the client establishes return reachability.
- **ADM-2.** `admit` returns one of four outcomes, each mapped to a
  `quinn_proto::Endpoint` call:
  - `Accept` → `accept`;
  - `Refuse` → `refuse`, which sends `CONNECTION_REFUSED`;
  - `Retry` → `retry`, which sends a stateless Retry. If the source is already
    validated, `retry` fails and the endpoint refuses instead;
  - `Ignore` → `ignore`, which sends nothing.
- **ADM-3.** Zakura's acceptor MUST return:
  1. `Ignore` for a banned IP;
  2. `Refuse` when the IP's established plus pending connections reach
     `max_connections_per_ip`;
  3. `Refuse` when `max_pending_per_ip` is set and the IP has that many
     handshakes in progress;
  4. `Refuse` when the endpoint has `max_pending_handshakes` handshakes in progress;
  5. `Retry` when `retry_threshold` is set, `validated` is false, and pending
     handshakes reach `retry_threshold`;
  6. `Accept` otherwise.
  Rules apply in that order. Zakura counts every per-IP rule by the source's
  admission host: an IPv4 address, after IPv4 transition encodings fold to it,
  or a global unicast IPv6 (2000::/3) address's /64. One host can hold every
  address in its /64, so an exact-address count would never bind it. Other
  IPv6 addresses, such as unique local and link-local, count exactly. Its
  `pending_group` returns the admission host, so the endpoint counts pending
  handshakes the same way. Zakura's acceptor applies rules 1, 2 and 4: it
  counts `pending_from_ip` with the IP's control handshakes and established
  connections, and counts
  `pending_total` with the control handshakes holding `max_pending_handshakes`
  permits. The endpoint applies rules 3 and 5 after the acceptor returns
  `Accept`, then its connection cap (ADM-12). Rules 3 and 4 both refuse, so
  their order doesn't change the result.
  Zakura's acceptor also refuses when the `max_connections` cap is full, and
  ignores attempts once shutdown starts.

  Inbound peers get Zakura's ordinary connection cap `N` and
  `max_pending_handshakes` less an outbound reserve of a quarter, rounded
  down but at least one slot once a cap is 2 or more. `N` is
  `[network.zakura] max_connections`, 256 when unset, lowered to the
  connections the memory plan funds with the required chain reactors
  (`MemoryPlan::local_limits`). Inbound peers get `N - max(1, N / 4)`
  connections and 24 of the default 32 handshakes. On Mainnet with the
  default config, `N` is 115 on a 16 GiB host and 256 from 27 GiB up, so
  inbound peers get 87 and 192 connections. The acceptor refuses once inbound connections
  fill their share. Rule 4 also counts `pending_total` with the inbound control
  handshakes against the inbound handshake share. The reserve stays free for
  this node's dials, so peers that dial
  in can't take the capacity its own peers need. Dials may still use any free
  slot. Zakura has no IP ban list yet, so
  rule 1 never fires.

  Rule 2 reserves the last available per-IP slot for a validated source.
  An unvalidated attempt MUST receive `Retry` before it consumes that slot.
  This applies to both the connection cap and the IP's share of the pending
  handshake budget. An IP at its established connection cap may start one
  validated handshake to replace a stale connection. An unvalidated attempt
  MUST receive `Retry` before it consumes that redial slot. Registration still
  enforces the established connection cap. When rule 2 or rule 4 is full,
  the acceptor returns `Retry` for an unvalidated source and `Refuse` for a
  validated source.

  Zakura's acceptor then charges the source's admission host one token of a
  handshake cadence: a bucket of `max_connections_per_ip` tokens (16 at the
  defaults) that refills over the dialer's shortest redial interval, 1 s, so
  every node the per-IP cap allows behind one address can redial once a
  second. It keeps one ledger for validated sources and one for unvalidated
  sources, each bounded at ADM-12's transport cap, `N + 10 +
  max_pending_handshakes` addresses: 157 on a 16 GiB Mainnet host and 298
  from 27 GiB up. A ledger drops only full buckets, so
  address churn can't erase debt. When the source's bucket is empty, or its
  ledger is full without it, the acceptor returns `Retry` for an unvalidated
  source and `Refuse` for a validated one. A spoofed Initial is never
  validated, so it can only drain the unvalidated ledger, and its victim
  answers the Retry with a validated Initial that the other ledger charges.
  Each ledger also has one node-wide bucket of 24 tokens that refills at 24
  a second. Its last 8 tokens are a reserve. While the node's bucket holds
  8 tokens or fewer, an attempt also spends a token from its address's
  share: a bucket of one token that refills at an eighth of the node's
  rate, 3 a second. Above the reserve, one address's
  default burst of 16 fits. An attempt that any bucket refuses keeps no
  token. When the node's bucket or the address's share is empty, the
  acceptor returns `Retry` for an unvalidated source and `Refuse` for a
  validated one. Busy addresses keep the node's bucket near the reserve,
  and each spends at most its share of the reserve, so fewer than eight
  addresses can't refuse every other address.
  The acceptor refunds every token, to the ledger it charged, when the
  attempt never starts TLS (`cancel_admission`). Every TLS start keeps its
  charge, including a failed handshake or a local refusal after TLS.

  Zakura's responder measures `control_timeout` (10 s) from the endpoint's
  `Accept` (`Conn::admitted_at`). The control exchange gets what TLS and the
  claim left of it, so an inbound attempt holds its handshake slot for at
  most `control_timeout` while `handshake_timeout_secs` is at most that.

  A control handshake is an inbound connection past TLS that hasn't
  registered yet. The transport stops counting a connection when TLS
  finishes, so Zakura counts it against its IP from then until registration.
- **ADM-4.** `admit` MUST NOT block. It reads in-memory state only.
- **ADM-5.** The endpoint MUST set:
  - `ServerConfig::max_incoming` to `max_incoming`;
  - `incoming_buffer_size` to `incoming_buffer_bytes`;
  - `incoming_buffer_size_total` to `incoming_buffer_total_bytes`.
  Each bound socket has its own `quinn-proto` endpoint, so these three limits
  apply per socket, and a node bound to IPv4 and IPv6 gets twice the
  allowance (V12 F-59). The pending-handshake, per-IP and connection caps
  stay global across sockets.
- **ADM-6.** When `handshake_timeout_secs` is set, every accepted handshake MUST
  finish within it. On expiry, the endpoint MUST drop the connecting attempt,
  which closes the connection, and count `zakura.quic.handshake.timed_out`.
- **ADM-7.** A pending handshake counts against its IP group,
  `Acceptor::pending_group` of its source IP, and against the endpoint
  from `Accept` until the handshake completes or fails. A failed or timed-out
  handshake keeps counting until its connection task has closed the
  connection, for at most 3 s. On success, the endpoint calls
  `Acceptor::handle` before the count drops, so an acceptor that claims its
  own accounting inside `handle` leaves no moment in which the IP counts
  nowhere.
- **ADM-8.** An established connection counts against its admitted IP until
  `Conn::closed()` resolves. The slot MUST NOT be released earlier.
- **ADM-9.** After the handshake, `Acceptor::handle` receives a `Conn` whose
  `remote_id()` is proven. Stage 2 (control hello, per-identity dedup, cohort
  check) stays in `zakura-network` and doesn't change.
- **ADM-10.** Retry tokens and stateless-reset tokens MUST use `quinn-proto`'s
  ring-backed defaults: a random `ring::hkdf::Prk` for tokens and a random
  `ring::hmac::Key` for resets. Each key is random per startup and never
  persists. `bind` keeps these defaults. `bind_with` MAY take both keys as
  endpoint inputs. Iroh's BLAKE3 keys go away.
- **ADM-11.** The endpoint task MUST remove a connection from its table only
  when `quinn-proto` reports the connection drained, and MUST NOT pass
  `quinn-proto` an event for a connection it already removed. A connection
  task that exits without a drained event reports one when it drops.
- **ADM-12.** The endpoint MUST hold at most `QuicBindConfig::max_connections`
  live QUIC connections across all its sockets. `bind` MUST refuse a cap of
  zero, since that endpoint could neither dial nor accept. A connection is live from
  `accept` or `connect` until it closes, so handshakes, dial attempts and
  established connections count. Each address attempt of a dial (DIAL-3)
  counts on its own. Closed connections move to ADM-13's allowance.
  - An attempt the acceptor and rules 3 and 5 accept MUST be refused while
    `max_connections - dial_reserve` live connections are held, or while
    `QuicBindConfig::max_inbound_connections` inbound ones are, when that is
    set. Refusing creates no connection state (SEC-3). Inbound attempts
    therefore never take the last `dial_reserve` slots, and peers that churn
    inbound connections can't stop this node's dials.
  - An inbound connection MUST count against `max_inbound_connections` from
    accept until it moves to ADM-13's closing allowance, or until its slot
    drops when that allowance is full. That includes a connection the
    acceptor already closed and dropped from its own accounting, such as one
    Zakura closes right after TLS for a bad control hello, so a peer that
    repeats such closes can't hold more live slots than the cap. Releasing
    the count at closing takes no dial room, because closing connections sit
    in their own allowance. The live and inbound counts MUST change in one
    atomic step, so each claim, and discovery's ceiling below, sees one
    snapshot of both.
  - A dial MUST claim a live slot for every address it will try (DIAL-3)
    before its first attempt. The complete reservation MUST be atomic across
    concurrent dials and inbound accepts. It tries at most the first
    `max_connections` addresses, so an idle endpoint can fit it. When the cap
    can't fit them all right now, it fails with `ConnectFailed(ConnectionLimit)`
    before sending any packet. A dial therefore never mixes this node's
    limit with the peer's results. Skipping
    a later address at the cap would either blame the peer for an address it
    never got to answer, since a signed record proves the node key and not
    that the node owns every address it lists, or call a dial that contacted
    the peer a local limit and retry it without backoff.
  - Discovery dials MUST leave one live slot below the inbound refusal
    threshold while inbound connections are under `max_inbound_connections`.
    Their ceiling is then
    `max_connections.saturating_sub(dial_reserve).saturating_sub(1)`. With
    Zakura's settings (below), that is 148 on a 16 GiB Mainnet host and 289
    from 27 GiB up. Once inbound holds its cap, inbound can't use that slot, so
    the ceiling is `max_connections.saturating_sub(dial_reserve)` (149 and
    290).
    `connect_discovery` caps its address list to this ceiling
    and atomically claims every attempt under it. A zero ceiling disables
    discovery dials and returns `ConnectionLimit`. Bootstrap and maintained
    dials use `connect` and may use the full transport cap. This prevents
    discovery records with unanswered addresses from consuming the last
    capacity available to inbound peers.
  - `QuicEndpoint::has_dial_capacity()` reports whether an ordinary dial would
    get a slot, and `has_discovery_capacity()` checks discovery's lower ceiling.
    `zakura-network` treats `ConnectionLimit` as its own resource limit,
    not the peer's fault. Its discovery dialer starts a dial only while both
    the handler's connection slots and discovery's transport ceiling have room, and
    waits one tick after a dial hits a local limit. Its supervised redials retry a limit hit
    before any packet was sent (admission or this cap) after the initial
    backoff, without counting an attempt or growing the backoff. A limit hit
    after the QUIC handshake, such as the pending control handshakes, counts
    as a failed attempt, so it can't make a bounded redial handshake with the
    peer forever. Without these, a full transport with free connection slots
    made the dialer spin.

  Zakura sets `max_connections` to its admitted-connection ceiling, the
  ordinary cap `N` (ADM-3) plus ten places held for preferred gateways, plus
  `max_pending_handshakes`: `N + 10 + max_pending_handshakes` (CTRL-26). On
  Mainnet with the default config, that is `115 + 10 + 32 = 157` on a
  16 GiB host and `256 + 10 + 32 = 298` from 27 GiB up. The pool's
  `Sessions` consumer decides how many of those connections memory funds.
  It sets `max_inbound_connections` to its inbound connection and handshake
  shares plus the gateway places (ADM-3): `87 + 10 + 24 = 121` on a 16 GiB
  host and `192 + 10 + 24 = 226` from 27 GiB up. It sets `dial_reserve` to the slots
  inbound can't hold, capped at one discovery record's 8 addresses and at
  least one slot: 8 at the defaults. With inbound full, discovery's ceiling leaves it
  the whole outbound share, and the reserve still fits one maintained
  dial of a full record. That holds whenever the handshake reserve is at
  least 8, so from 32 pending handshakes up. Below that the reserve keeps its
  full record first, and discovery gets what's left above inbound, which is
  zero when inbound can't hold only 8 slots or fewer. Endpoint startup
  refuses a remote `zakura.bootstrap_peers` identity whose dial would make
  more address attempts than the reserve (`QuicEndpoint::dial_attempt_count`
  counts them as DIAL-2 picks them), so each bootstrap dial fits it whenever
  nothing else holds it. Legacy upgrade hand-offs carry at most 8 addresses,
  so they fit too unless the reserve is smaller than 8. Below that, a
  hand-off with more addresses than the reserve can't start while inbound
  is full, and the legacy handshake that carried it keeps the legacy
  connection (COMPAT-7). A maintained
  dial that doesn't fit right now fails with `ConnectionLimit` and retries
  without counting an attempt.
- **ADM-13.** When a connection closes, its connection task MUST release the
  stream payload `quinn-proto` still holds, then move its slot from ADM-12's
  live count to `QuicBindConfig::max_closing_connections`.
  - `quinn-proto` keeps every stream's buffers until the connection drains,
    three PTOs after close, and the PTO adds the peer's advertised
    `max_ack_delay` (up to 2^14 ms). A closed connection neither sends nor
    receives stream data, so the task stops every receive half that may still
    buffer data, streams the application never accepted included, and resets
    every send half that may still hold unacknowledged data. It tracks which
    streams those are as they open, end, stop and reset, so the work is
    bounded by the open streams.
  - The endpoint queues at most 64 KiB of datagrams for a closed connection
    (`CLOSING_QUEUE_BYTES`) instead of DRV-3's 16 MiB. A closed connection
    only answers with CONNECTION_CLOSE. When the slot moves, the endpoint
    switches to that limit first, then the task drops and refunds the
    datagrams already queued at the switch, and only then does the live slot
    free. Datagrams that arrive later sit under the closing limit and are
    handled as usual, so concurrent arrivals can't extend that work. An
    endpoint send racing the switch can add one datagram. That queue counts
    against its socket's `SOCKET_DATAGRAM_QUEUE_BYTES`, so beyond bookkeeping
    a closed connection costs the CTRL-26 budget nothing.
  - The task MUST drop the connection's state `SHUTDOWN_DRAIN` (3 s) after
    the close, even if `quinn-proto` is still draining. Its drain lasts
    three PTOs, which the peer's RTT sets, so without the cap a slow or
    delaying peer could hold a closing slot for as long as it liked. A late
    packet after the cap at worst draws a stateless reset.
  - If `max_closing_connections` are already held, the task MUST drop the
    connection's state at once instead of draining it. A late packet for it
    gets at most a stateless reset. Admission never counts closed
    connections, so draining can't refuse an inbound peer. Handshakes still
    count as live, and ADM-3's per-IP and pending-handshake rules bound
    those.

  Zakura sets `max_closing_connections` to twice ADM-12's
  `max_connections`, `2 × (N + 10 + max_pending_handshakes)`: 314 on a
  16 GiB Mainnet host and 596 from 27 GiB up. A peer that completes handshakes and
  gets rejected over and over can fill that allowance. Later closes then skip
  their drain, but the closed connections take no live slot, so admission
  and dials are unaffected by them. This replaces a table in which each closed
  connection kept its stream buffers, up to 64 MiB of window credit, for up
  to three PTOs.

## 8. Dialing

- **DIAL-1.** `connect(NodeAddr, alpns)` MUST refuse a `NodeId` that names
  the local node, before sending any packet: the local `NodeId`, and every
  ID the local credential would prove to a dialer (TLS-7), which are the
  prefixes of its key list that keep its signing keys. A node that has
  added a key therefore can't connect to itself through a stale record or
  config entry that names its earlier ID.
- **DIAL-2.** `connect` MUST canonicalize, deduplicate and filter the addresses.
  It keeps only addresses whose family has a bound socket. If none remain, it
  fails with `ConnectFailed(NoUsableAddress)`.
- **DIAL-3.** With several addresses, `connect` MUST start one handshake per
  address in the given order, `dial_stagger_ms` apart. It MUST keep the first
  handshake that completes and close the others with application code 0. It
  fails only when all attempts fail.
- **DIAL-4.** The handshake deadline (ADM-6) also applies to each dial attempt.
  A caller's timeout around the whole dial MUST cover the last attempt:
  `dial_stagger` × (addresses − 1) plus the handshake deadline, or the idle
  timeout when the deadline is unset.
- **DIAL-5.** An ALPN mismatch MUST surface as `ConnectFailed(AlpnMismatch)`.
  `zakura-network` MUST back off from that peer for at least 10 minutes, so the
  node doesn't redial another cohort in a loop. The backoff applies to the
  node ID, whatever addresses its later records advertise. Each address keeps
  the ordinary dial backoff, because the dial error doesn't say which address
  mismatched. A legacy upgrade hint isn't signed, and the mismatch fails before
  TLS authenticates the node ID, so a hint's backoff applies to that node ID
  and address set only.
- **DIAL-6.** The dialer's admitted IP is the address of the winning attempt.
- **DIAL-7.** A connection uses one path. `quinn-proto` has no multipath.
- **DIAL-9.** A dial that reaches its node under another `NodeId` (TLS-7)
  succeeded: the node moved from the dialed ID to the one it answers with.
  `zakura-network` MUST:
  1. register the connection once, under the ID the node answers with, and
     hold the dial's connection slot under that ID. The connection limits
     apply to that ID as they applied to the dialed one. A dial to a
     preferred gateway's ID claims a held place, which the node that
     answers keeps under its own ID when its handshake proved the gateway's
     ID (DIAL-10). A dial charged to the last authenticated ID can be
     answered by a node that didn't, and a second connected node of one key
     holder makes its gateway ambiguous. A higher-ranked gateway that fits
     in an ordinary outbound slot MUST stay connected there if promoting it
     would move an eligible incumbent above the ordinary inbound share.
     Ranking updates and slot releases defer the same swap until it fits.
     When counting a displaced slot
     as ordinary would exceed the ordinary cap or its inbound share,
     the dial MUST close before its control handshake. Discovery records a
     local limit. A maintained dial counts the completed TLS attempt as a
     failure for its retry policy. Otherwise one gateway could answer each
     dial under a new ID and turn every held place into an ordinary slot of
     its own. A dial to an ID known to have moved first claims under the last
     authenticated ID. For discovery, both this claim and a move that adds an
     ordinary slot MUST
     respect the ordinary discovery ceiling that leaves room for bootstrap.
     If ordinary capacity is full, a preferred gateway may retry under its
     original ID once per 30 seconds. The node that answers keeps the place
     under either ID, so the retry serves a gateway that went back to its
     original ID and one that reconnects under its new ID. The same limits
     apply after TLS on every retry. While a moved gateway waits for that
     probe and its current ID cannot take a slot, the next reachable gateway
     may use the held place. Discovery admits at most one attempt per known
     current ID across its preferred and ordinary passes;
  2. record no failure and no backoff against the dialed ID in the
     discovery book, and count the registration as a success for the book's
     entries of both IDs. Once TLS authenticates the peer, discovery tracks
     registration health and credits the result using that attempt's peer ID;
  3. treat the node as connected, under either ID, wherever it decides
     whether to dial: a maintained bootstrap peer, a discovery candidate
     and a preferred gateway named by the earlier ID are left alone while
     the node is registered;
  4. if the dialer sees the authenticated ID registered at its check after
     TLS, close the new connection with application code 0 before sending
     the control handshake. A discovery
     attempt closed this way ends as connected elsewhere, with no failure,
     even if the registered connection ends before discovery processes the close.
     A maintained dial treats it as it treats any closed duplicate: it
     waits on the registered connection, and counts a failure only if that
     connection ends before it is healthy. Registrations visible only to
     the listener, and registrations made after the dialer's check, follow
     the ordinary duplicate policy.

  The dialer remembers moves in memory, at most 1,024, and learns one again
  with one dial after a restart. It keeps the book's entry of the earlier
  ID, since relays carry that record until it expires, and a dial to it
  still reaches the node. While the current ID is registered and the move is
  remembered, the earlier ID still resolves its gateway prefix after its book
  record is evicted. Distinct full IDs sharing a gateway prefix remain ambiguous.
  A `zakura.bootstrap_peers` entry that names a
  moved node logs one warning per start. A pinned
  `network.unconditional_peers` entry and a preferred gateway's held place
  follow a moved node through what its connection proved (DIAL-10), not
  through this table.
- **DIAL-10.** A connection's peer is still the node of each earlier
  `NodeId` its handshake proved (TLS-8), whichever end opened the
  connection. `zakura-network` MUST take a peer for the node an ID names
  only on that proof or on the ID the connection registered under, where it
  knows a node by an ID the node may have moved on from:
  1. a pinned `network.unconditional_peers` entry is proven by the
     connection registered under its `NodeId`, or without one by a
     connection whose handshake proved that ID as an earlier one. The peer
     then counts as connected and its address is exempt, as for a pin that
     names its current ID, and the node logs one warning per start that
     asks for the new ID. A pin still means that the peer holds the keys
     the pinned ID names;
  2. a connected node answers for the mining gateway its `NodeId` names
     and for the gateway each proven earlier ID names. A gateway that
     blocks name by an earlier ID therefore fills its held place under the
     ID it has now, on a dial and on a call in. A gateway that two or more
     connected nodes answer for is ambiguous and holds no place, as when
     two nodes share its ID, so one key holder's nodes never fill more
     than the gateway's one place. An ambiguous gateway is resolved again
     when the next ranking is applied. Gateways that name one node count
     once towards the hold and the node fills one place. While a dial to
     the earlier ID is in flight, the gateway goes on naming that ID and
     the dial settles it. If the dial ends before settling and releases
     the last slot under that ID, a connected node that uniquely proves
     the gateway takes its place immediately. A proof that makes a gateway
     ambiguous leaves its member's slot an ordinary one. If this increases the ordinary
     total or the ordinary inbound count beyond its respective limit,
     a caller is refused its slot and a dial closes as DIAL-9 says,
     whichever place the new node itself would fill.

  The proven IDs are kept while the connection holds its slot or its
  registration, at most 30 for each. An inbound moved peer isn't linked to
  its earlier ID in the discovery book, so discovery may still dial that
  ID once and close the dial as a duplicate (DIAL-9).
- **DIAL-8.** When its hello spans two or more Initial datagrams, the dialer
  MUST send one more Initial datagram right after it: a PING, which
  `quinn-proto` pads to 1,200 bytes like every datagram that carries a
  dialer's Initial packet. Until it validates the dialer's address, a
  listener may send only three times what it received (RFC 9000 §8.1). The
  hello's 2,400 bytes allow 7,200, short of the listener's first flight of
  about 7.9 KB (TLS-4, TLS-9). With the padding the allowance is 10,800
  bytes, so the listener sends its whole flight at once and the dial
  completes in one round trip. A one-datagram hello isn't padded: a
  listener refuses it at its first packet and keeps no state, so a padding
  datagram would start an attempt of its own with no hello in it (ADM-1).
  A hello that waits on a full send buffer is still padded: the dialer
  counts the datagrams it built, not those its socket took, and queues the
  PING once the whole hello is built. The PING is sent only once, before
  any reply arrives, so a retried hello, which carries its Retry token and
  is validated, isn't padded.

## 9. Transport control

All keys live in `[network.zakura.quic]`. `zakurad` reads them at startup.
Changing a key needs a restart.

Rules for every key:

- **CTRL-0.** Defaults MUST reproduce the Iroh backend's behavior, except where
  a row says otherwise. Startup MUST fail with a clear error when a value is
  out of range. Only `zakura-quic/src/config.rs` and the driver's
  per-connection transport builder may call `quinn-proto` config setters.
  The first release keeps the Iroh backend's admission and timer values. A
  later release may tighten them only with the SEC-4 measurement.

### 9.1 Configuration keys

| ID | Key | Type | Default | Range | quinn-proto mapping | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| CTRL-1 | `recv_buffer_bytes` | u32 | 7,340,032 | 65,536 – 1 GiB | `socket2` `set_recv_buffer_size` | The Iroh backend's netwatch value |
| CTRL-2 | `send_buffer_bytes` | u32 | 7,340,032 | 65,536 – 1 GiB | `socket2` `set_send_buffer_size` | The Iroh backend's netwatch value |
| CTRL-3 | `congestion_controller` | enum `cubic` \| `new_reno` | `cubic` | — | `congestion_controller_factory` | MUST be set explicitly, even for the default. Changing the default needs the PLAN step 12 fleet A/B and a spec change. The driver wraps the factory per connection to observe the controller (OBS-12). **Changed in 0.39.** `cubic` is `zakura-quic`'s RFC 9438 controller, not `quinn-proto`'s: its congestion-avoidance epoch MUST exclude idle periods (RFC 9438 §5.8): when an ACK batch leaves nothing in flight, the next ACK moves the epoch start forward by the time from draining the path to sending the next acknowledged packet, and one ACK MUST NOT grow the target window past 1.5 × the window (§4.2). **Changed in 0.51.** `cubic` follows RFC 7661 for a rate-limited sender: ACKs grow the window by the standard rules while a round trip within the last max(3 × RTT, 1 s) delivered at least half the window (§4.3), and a window that no round trip validated for 60 s becomes the larger of its half and the initial window (§4.4.3). `new_reno` stays `quinn-proto`'s. |
| CTRL-4 | `initial_window_bytes` | optional u64 | 524,288 (512 KiB) | 14,720 – 16 MiB | `{Cubic,NewReno}Config::initial_window` | **Changed in 0.37.** Overrides `quinn-proto`'s ~12 KiB default (CTRL-0). Small per-peer BPv1 part bursts (~32–64 KiB for a 2 MiB block) leave CUBIC application-limited and trap fresh connections around 65–96 KiB for tens of minutes; starting at 512 KiB removes cold-start pacing without increasing congestion in 80-node 2 MiB fleet trials. Unset in code (`None`) keeps `quinn-proto`'s controller default. |
| CTRL-41 | `min_window_bytes` | optional u64 | unset | 14,720 – 16 MiB | `zakura-quic`'s CUBIC | **New in 0.39.** A loss stops reducing the window at this floor. A loss below the floor keeps the current window. Persistent congestion still drops to two datagrams (RFC 9002 §7.6.2). Unset keeps RFC 9002's two-datagram minimum. Startup fails when it is set with `new_reno`. |
| CTRL-5 | `stream_receive_window_bytes` | u32 | 16 MiB | 64 KiB – 256 MiB | `stream_receive_window` | The Iroh backend's constant |
| CTRL-6 | `receive_window_bytes` | optional u32 | unset (32 MiB) | 64 KiB – 1 GiB | `receive_window` | The Iroh backend's constant; the window each connection starts with, which may be below CTRL-5. Unset lets an application choose a smaller handshake window, as Zakura's control share does |
| CTRL-7 | `send_window_bytes` | u64 | 32 MiB | 64 KiB – 1 GiB | `send_window` | The Iroh backend's constant. It caps the leased send window (CTRL-26), and so the gated window (CTRL-42). |
| CTRL-42 | `unsent_low_watermark_bytes` | optional u64 | unset | 16 KiB – 1 GiB | `Connection::set_send_window` before each batch of events | **New in 0.45.** The connection task sets the send window to the congestion window, or the bytes in flight when larger, plus this value, capped at the send window the connection holds (CTRL-26), which CTRL-7 caps. An endpoint may bind with a send window below the watermark and raise it at admission (API-9); `zakura-network` refuses a watermark above CTRL-7. `quinn-proto` then holds about this much stream data unsent once the congestion window is full, like Linux's `TCP_NOTSENT_LOWAT`, and the rest of a write waits in the handle's queue. Unset, the task gives `quinn-proto` the leased send window (CTRL-26) as it is. Off by default until a fleet trial measures it. |
| CTRL-9 | `ack_frequency` | bool | `false` | — | `ack_frequency_config` | Sends ACK_FREQUENCY frames when `true` (WIRE-9) |
| CTRL-10 | `idle_timeout_secs` | u32 | 150 | 30 – 600 | `max_idle_timeout` | The Iroh backend's constant. MUST exceed `keep_alive_interval_secs` × 3. |
| CTRL-11 | `keep_alive_interval_secs` | u32 | 10 | 1 – 60 | `keep_alive_interval` | The Iroh backend's value |
| CTRL-12 | `gso` | bool | `true` | — | `enable_segmentation_offload`, and SOCK-13's GSO and GRO | Off also when the kernel lacks GSO |
| CTRL-13 | `initial_mtu` | u16 | 1,200 | 1,200 – 1,500 | `initial_mtu` | |
| CTRL-14 | `mtu_discovery` | bool | `true` | — | `mtu_discovery_config` (`None` when off) | Runs only when the socket accepts `PMTUDISC_PROBE` (SOCK-13) |
| CTRL-17 | `handshake_timeout_secs` | optional u32 | 10 | 2 – 60 | tokio timeout around the connecting attempt | **New**. Iroh had no deadline: only the 150 s idle timeout bounded a handshake. ADM-3 rule 4 makes a stalled handshake hold an admission slot, so a 10 s default bounds it. |
| CTRL-18 | `max_incoming` | u32 | 65,536 | 16 – 65,536 | `ServerConfig::max_incoming` | `quinn-proto`'s default; Iroh had no endpoint-level setter |
| CTRL-19 | `incoming_buffer_bytes` | u64 | 10 MiB | 4,096 – 10 MiB | `incoming_buffer_size` | `quinn-proto`'s default. 0-RTT is refused, so only Initial packets wait here. |
| CTRL-20 | `incoming_buffer_total_bytes` | u64 | 100 MiB | ≥ CTRL-19, ≤ 100 MiB | `incoming_buffer_size_total` | `quinn-proto`'s default |
| CTRL-21 | `max_pending_per_ip` | optional u32 | unset | 1 – 64 | endpoint (ADM-3) | **New**, off by default |
| CTRL-22 | `retry_threshold` | optional u32 | 8 | 0 – CTRL-18 | endpoint (ADM-3); 0 = always Retry unvalidated sources; CTRL-18 = never | **New**. Iroh never sent Retry. With 8, spoofed sources hold at most 8 of the `max_pending_handshakes` slots, and honest peers pay one extra round trip only while 8 handshakes are pending. |
| CTRL-23 | `dial_stagger_ms` | u32 | 250 | 0 – 5,000 | dialer (DIAL-3) | **New** |
| CTRL-24 | `kernel_drop_poll_secs` | u32 | 10 | 1 – 300 | SOCK-7 | **New**, Linux only |

These keys stay in `[network.zakura]` and keep their meaning:
`listen_addr`, `max_connections_per_ip` (16, per IPv4 address or global
IPv6 /64, ADM-3), `max_pending_handshakes` (32), `stream_open_rate_per_second`,
`message_rate_per_second` and the handshake's `max_open_streams`.
`max_connections` becomes optional: it is a ceiling on admitted connections,
256 when unset, and memory decides how many of them the node funds (CTRL-26).
`peer_memory_budget_bytes` is deprecated and ignored. A config that sets it
still loads, and `zakurad start` warns that `[memory] budget` replaces it.
An old generated `[network.zakura.quic] receive_window_bytes = 33554432`
reads as unset, so those nodes also get the small handshake windows.

- **CTRL-26.** One node-wide memory budget funds every v2 P2P term, not only
  the QUIC windows. `[memory] budget` sets it, and its default `"auto"` reads
  the tightest of host RAM and the cgroup limit. The node derives the logical
  P2P budget `B = (budget − base − sidecar) / ρ`. `base` is the process's
  non-P2P memory, `sidecar` a managed `zcashd`'s, and `ρ` the allocator
  overhead. `crates/zakura-network/src/zakura/memory/draft.rs` holds their
  draft values until fleet measurements replace them. `B` bounds every byte
  the pool and the fixed terms count. `base` and `ρ` are measured peaks, not
  bounds, so the process's total RSS is a target.
  - **Handshake windows.** A connection in its handshake opens with
    `CONTROL_RECEIVE_BYTES` of receive window and
    `HANDSHAKE_SEND_WINDOW_BYTES` of send window. Both are QUIC's 64 KiB
    minimum, so a pending handshake holds 128 KiB, not 64 MiB.
  - **Connection bases.** Admission leases each connection's transport base
    `t` from the pool's `Sessions` consumer: the control receive share, one
    maximal block-sync frame of send window and discovery's unsolicited
    receive share. Admission adds each negotiated reactor's receive part:
    its unsolicited receive bytes, including one maximal frame, and its
    session part, which holds serving output and bookkeeping. Funding every
    negotiated session at admission means a session that opens later never
    waits on the pool. Inbound connections hold at most three quarters of
    the `Sessions` share, so dials keep a quarter. The connection cap stops
    at the required-chain connections the share funds, so the node doesn't
    complete handshakes it would refuse. An idle peer holds only its
    bases.
  - **Request credit.** Block sync leases a request's expected response
    bytes before it sends the request, and raises the connection's receive
    window by them (API-9). Reads move those bytes from credit to held
    memory on the same lease (API-10). A request that ends short
    (`RangeUnavailable`, a shorter body or a timeout) lowers the window by
    its unspent bytes at once. Those bytes stay leased
    until a load snapshot that reflects the shrink shows no unspent credit
    above the remaining drains, or until the connection closes.
  - **Transaction bodies.** A `tx-relay` fetch leases nothing and adds no
    receive credit. The body arrives within the data stream's base, which
    holds one maximal `Tx` frame. On arrival, `tx-relay` leases the body's
    bytes from `Tx`, charged to the peer's quarter of that consumer. The
    lease covers the body until the mempool decides it. A body that finds no
    room is dropped unread, and the transaction is fetched again later.
  - **Send windows.** A connection's send window starts at its base, which
    holds one maximal block-sync frame. The base sets the window's size so
    that one block fits. It keeps no room free: serving's unacknowledged
    bytes can fill the window, and stream priority (CTRL-40) decides which
    stream gets the room that acknowledgments free. A connection ticks every
    50 ms (one `LOAD_INTERVAL`) only while its send window is above its base
    or its latest load snapshot showed output waiting. On each tick, a
    connection with output waiting leases growth from the `Serving` consumer
    toward `min(2 × cwnd, serving_per_peer)`, and never past
    `[network.zakura.quic] send_window_bytes` (32 MiB by default).
    `serving_per_peer` defaults to 96 MiB, and `PeerSubPool` shares `Serving`
    fairly across peers. After
    four ticks with no output waiting and no accepted bytes, the window
    shrinks back to its base. The shrunk bytes stay leased until the
    connection accepts a byte after a snapshot reflected the shrink, or until
    it closes. A lease that drains waits for a load snapshot that changes,
    not for a tick.
  - **Startup plan.** At startup the node checks that its fixed terms, its
    reserves and the bulk consumers' floors fit in `B`. Fixed terms are the
    socket datagram queues, incoming buffers, pending handshakes, the header
    chain, discovery tables, `tx-relay` maps, state reads, the mempool and,
    in `Dual` mode, legacy TCP ingress. State reads are
    the state's read limit, which the node derives from its read
    concurrency, plus the state's parser allowance. The reserves fund `Control`, `Propagation` and
    `Consensus`. The `Consensus` reserve holds block sync's commit window at
    admission's charge per block: one checkpoint range, which the checkpoint
    byte rule bounds at about 170 MiB, or the 512 MiB semantic window above
    the last checkpoint, whichever is larger. The `Sessions` floor funds 19
    full connections on Mainnet. With the draft values, BPv1 on and
    `p2p_stack = "zakura"`, Mainnet, Testnet and Regtest need a host of
    about 10.5 GiB. In `Dual` mode, legacy TCP ingress and one legacy read
    add 1.2 GiB of fixed terms, and Mainnet needs about 11.9 GiB. Below its minimum, the node starts with no shared space and
    logs one warning that lists every term and each raised setting that adds
    to them. It refuses only once the draft constants are measured.
  - **BPv1.** BPv1 runs by default on v2 stacks. While it runs, the
    `Propagation` reserve covers what BPv1 retains for its concurrent blocks, in place of
    the tip-block term. It holds the block table's part and metadata budgets,
    one largest `HeaderMeta` and local encoding per concurrent block, the
    proposer's prepared encodings plus as many encodes in flight and one
    restore of an evicted encoding, and assembled blocks until their verdict: one per concurrent block, plus one
    per block a next block displaces (`bpv1-83`), because a displaced block
    stays in the verifier until its verdict. Each assembled block counts its
    raw bytes and its worst-case decoded block, which assembly holds together
    while it parses. The reserve also holds the Reed–Solomon coders' work
    buffers: the coders the stripe jobs share, four for each stripe-job
    permit on a host with four or more threads, and an encoder for each
    encode in flight and for the restore. On Mainnet, with 4 stripe-job
    permits, that is 451,822,464 B, not 32,000,000 B. BPv1 holds these bytes as
    `Propagation` leases, so they never wait behind bulk consumers. Each
    BPv1 session funds its base `b_bpv1` from `Sessions` when BPv1 admits the
    peer: its unsolicited receive credit, its output gates, its held frames
    and its early records. BPv1 adds 19.0 MiB to a full connection, so a
    16 GiB Mainnet host funds 53 full connections, not the 88 it funds with
    `enabled = false`, and the smallest Mainnet host is about 10.5 GiB, not
    9.6 GiB.
  - **Preferred gateways.** A mining node holds up to ten connection places
    above `max_connections` for the mining gateways it ranks highest. While
    places are held, ordinary connections leave one full connection's bases
    of the `Sessions` share free for each, but never so much that the share
    funds fewer connections than its floor. A gateway may lease anything left
    in the share. The caps that scale with connections count the held places.
  - **Operator settings.** The bulk consumers share `S` equally, and no
    setting changes their weights or caps. A raised setting that adds to a
    fixed term or a reserve (larger static windows, more handshakes, a larger
    mempool or state read limit, or BPv1's part buffer and concurrent blocks)
    is named in the startup warning when the plan exceeds `B`. While the node
    runs, it warns about an overrun at most once every 10 minutes, and
    short-lived leases stay within what remains of `B`.
  - **Throughput.** A budget below the workload's demand can delay a peer's
    requests, serving output or send-window growth. That costs throughput
    and keeps RSS bounded. A local memory limit never faults or penalizes a
    peer.

  Each bound socket still queues at most `SOCKET_DATAGRAM_QUEUE_BYTES`
  (256 MiB, DRV-3), and a closed connection releases its stream buffers
  under ADM-13. `base` and `ρ` cover connection and stream bookkeeping and
  allocator overhead, which the pool doesn't lease. The pool also doesn't
  lease our writes still waiting for send credit (DRV-4), each stream's
  read-ahead (DRV-6, up to 64 KiB per stream) or the receive-window floor
  (API-9, up to 64 KiB per connection), so they come on top of `B`.

No release compiles both backends. There is no `transport` switch: the release
that adds the direct backend deletes the Iroh backend (PLAN step 10).

`[network.zakura] nat_traversal = true` MUST fail at startup. The error MUST say that hole punching was removed and name this spec.

Version 0.6 removed `bbr3`, `max_send_rate_bytes_per_second`,
`path_keep_alive_interval_secs` and `path_idle_timeout_secs`. Version 0.7
removed `qlog_dir`. A config that
sets a removed key MUST fail at startup with an unknown-key error.

### 9.2 Fixed settings

These are not configurable. Changing one needs a spec change.

- **CTRL-31.** Loss detection (`packet_threshold`, `time_threshold`,
  `initial_rtt`, `persistent_congestion_threshold`) and `max_ack_delay` stay at
  `quinn-proto` defaults.
- **CTRL-32.** `send_fairness` stays at `quinn-proto`'s default (on).

### 9.3 Stream priority

- **CTRL-40.** `zakura-network` sets each service stream's priority from its
  declaration when it admits the stream's session, on both the opening and the
  accepting side. Block announcements and control messages MUST run at a
  higher priority than bulk transfer on the same connection: BPv1 control
  (30), BPv1 data (20) and header sync (10) run above block sync, discovery,
  legacy gossip and tx relay (0). Priority is local and never on the wire.
  **Changed in 0.40.** Writers blocked on the connection's send window
  resume highest priority first; equal priorities keep `quinn-proto`'s
  order. **Changed in 0.45.**

## 10. Migration

- **PATH-3.** A connection has one path. When the peer migrates to a new
  address (WIRE-11), the endpoint MUST check the new IP against
  `Acceptor::is_banned`. `quinn-proto` emits no migration event, so the
  connection task compares `remote_address()` with the last seen value after
  each batch of input, before it transmits. While the address differs from the
  admitted one, it re-checks at each 10 s sample (OBS-3), so a ban that lands
  after the move still applies. If the new IP is banned, it MUST close the connection
  with application code 0 and reason `banned path`, and count
  `zakura.quic.paths.closed_banned`. Only a peer that holds the connection's
  keys can migrate, so PATH-3 guards against ban evasion, not against
  unauthenticated traffic.
- **PATH-4.** Migrations MUST NOT change the admitted IP. Per-IP accounting
  (ADM-7, ADM-8) uses only the admitted IP.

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
| `zakura.quic.socket.send_dropped` / `.send_errors` | counter | Sends dropped for a droppable error (an oversized MTU probe or a vanished source address), and other send errors |
| `zakura.quic.socket.send_wouldblock` | counter | Connection transmits the socket refused with `WouldBlock`, in whole or after some datagrams left (SOCK-6) |
| `zakura.quic.socket.max_burst_datagrams{family}` | gauge | The most datagrams one connection handed the socket in one transmit pass during the last 10 s flush interval; `family` is the socket's `ipv4` or `ipv6` |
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
  - `SendStream`: `write_all`, `write_chunk` (no copy), `flush`,
    `set_priority`, `priority`, `set_write_ahead`, `write_ahead`, `finish`,
    `reset` and `stopped`. `set_write_ahead` sets the DRV-4 write-ahead,
    capped at `MAX_WRITE_AHEAD_BYTES`. **Changed in 0.48.** `set_priority`
    maps to `quinn-proto`'s stream priority (higher first) and is ordered
    with the stream's writes. `priority` returns the value the handle last
    set.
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

  Step 4 waits up to 1 s for connection tasks to drop their handles to the
  socket, so the port is free when `shutdown` returns. An endpoint task that
  hasn't stopped 2 s after the drain bound is aborted, and dropping the task
  gives up its handle to the socket.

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
    granted credit. The call returns its sequence number, which the load
    snapshot's `limits_applied` reaches once the task applied it.
  - `Conn::load() -> ConnLoad` reads a snapshot the connection task publishes
    at most every `LOAD_INTERVAL` (50 ms) while active, and once more when it
    goes idle. It never waits on the connection task. It holds the peer's
    current address, delivered stream bytes, stream bytes `quinn-proto`
    accepted for sending (`accepted_send_bytes`), queued stream bytes, the
    path's congestion window (`cwnd`), blocked send streams, queued datagram
    bytes and queue drops (DRV-3), the peer's open streams, the current
    limits, the last applied `set_limits` call (`limits_applied`), the
    receive credit the peer still holds above the window
    (`receive_credit_excess`), received UDP and frame counters (ACK, PING,
    STREAM, `DATA_BLOCKED`, `STREAM_DATA_BLOCKED`, `RESET_STREAM` and the
    rest), send errors, and the packets sent and declared lost since the
    connection opened, across path migrations. **Changed in 0.48.**
  - `receive_credit_excess` can read high. The task counts its own reads and
    the readable bytes it discards when it stops a stream. `quinn-proto`
    also repays the excess with bytes it discards itself, a peer's reset or
    data for a stopped stream, and doesn't report them. A high value delays
    growth until reads correct it.
  - The task never gives `quinn-proto` a receive window below a floor: the
    target window, an eighth of `receive_window` or 64 KiB (the stream
    read-ahead, DRV-6), whichever is smallest. The floor keeps the peer
    sending, so reads keep coming and correct a high
    `receive_credit_excess`. The floor grants the peer at most its own size
    beyond what the task owes, and `receive_credit_excess` counts those
    bytes. A target of 0 still stops the peer.
  - `quinn-proto` 0.11 exposes neither the unread bytes in its receive
    buffers nor a runtime per-stream receive window. The receive windows bound
    both: a peer holds at most `receive_window` of unread data per
    connection, and CTRL-26 bounds the sum across admitted connections.
  - `quinn-proto` 0.11.19 adds a window's growth to `MAX_DATA` without first
    paying the debt an earlier shrink left. The connection task tracks that
    debt and absorbs it before it grows the window, so a grow after a shrink
    grants the peer at most the receive-window floor beyond the target
    window.
- **API-10.** Credit holds. `RecvStream::hold_credit(bytes)` returns a
  `CreditHold` for bytes the application has read but still keeps. The
  connection task subtracts every live hold from the receive window, so
  unread bytes plus held bytes stay within the window `set_limits` gave,
  plus at most the receive-window floor (API-9).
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
    `quinn-proto` has is at or below half. A smaller grow waits for more
    releases, with no time limit. It can't stall the peer: the window
    `quinn-proto` has is then above half, so a peer without credit left bytes
    to read, and those reads grant more. A shrink and a `set_limits` window
    apply at once. **Changed in 0.50.**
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
| A segmented send that fails with `EIO` goes out again one datagram at a time with the batch's addresses; three such failures in a row turn GSO off, and a success in between resets the count; a retry the socket blocks returns `WouldBlock` that names the bytes already sent, and the connection counts those as sent and keeps the rest | SOCK-6, SOCK-13 |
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
| A write the peer's window can't take waits at the default write-ahead and returns at once on a stream that raised it; `set_write_ahead` caps at 256 KiB | DRV-4, API-5 |
| A rebind starts only after the old socket closed, also when a connection task drops the last handle on another thread | SOCK-9 |
| Dropping the last `Conn` closes the connection | DRV-7 |
| GRO segments don't share an allocation | DRV-3 |
| A stopped stream returns its credit; a cancelled `accept_bi` hands its stream to the next call | DRV-9, DRV-10 |
| `SendStream::stopped` resolves with the peer's code when the peer stops the stream, and with the close reason when the connection closes | API-5, DRV-9 |
| Raising the stream limit admits a blocked opener; the load snapshot reports delivered bytes, accepted send bytes, path `cwnd`, open streams and the path; the final sample names the local close cause | API-9, OBS-3 |
| A shrink below granted credit becomes debt that reads repay before a new grant (pins `quinn-proto`); a greedy sender's delivered minus released bytes never exceed the window under random holds, reads and releases; releasing a hold unblocks a sender stuck on `DATA_BLOCKED`; per-frame releases send no MAX_DATA until the grows reach an eighth of the window, however long that takes, a peer that uses its credit while a grow waits gets more from the reads alone, and a shrink or a new limit applies at once | API-10 |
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
| CUBIC: an idle gap leaves the epoch unchanged, and sparse sends that drain between them add at most one second to it; a burst of half the window or more grows it, and a smaller burst doesn't; a window that went unvalidated for 60 s returns to the initial window from below and halves from above, and a loss restarts the 60 s; one ACK grows the window by at most one datagram and one round trip by at most half; the window regrows past its last maximum without loss; losses respect `min_window_bytes` and persistent congestion drops below it | CTRL-3, CTRL-41 |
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

## 17a. Changes in version 0.2

The first implementation changed these requirements:

- **DEP-6.** The audit backlog file lives under `qa/supply-chain/`.
- **SOCK-1.** States that a peer-opened path to a second socket never
  validates. The interop probe found this with a node bound to both loopback
  families.
- **WIRE-9.** noq always sends `min_ack_delay`, and so does Iroh 1.1; version
  0.1 said the parameter was absent by default.
- **ADM-1.** `admit` takes an `IncomingInfo` that also carries the endpoint's
  pending handshake counts, so the acceptor can apply ADM-3 without its own table.
- **ADM-3.** The endpoint applies rules 3 and 5 and the acceptor applies rules
  1, 2 and 4. Zakura's acceptor also refuses at the `max_connections` cap.
- **PATH-3.** The path 0 check runs at each 10 s sample only.
- **OBS-3.** Rows come from a `ConnObserver` callback and use Zakura's hashed
  peer label and redaction.
- **API-2.** `serve` returns `Result<(), BindError>` and spawns its loops;
  `shutdown` takes `&self`; `config()` and `set_conn_observer()` are added.
- **API-3.** `admit` takes `&IncomingInfo`; `handle` returns a boxed future and
  takes only the `Conn`; `is_banned` is added.
- **API-6.** `ConnectError` adds `Endpoint` and `Tls`.
- **API-7.** Dropping the last handle also closes the endpoint. An embedded
  node that drops its future without calling `shutdown` got its port back
  under Iroh and must still get it back.

## 17b. Changes in version 0.3

The V12 audit of the first implementation (run 8760) changed these
requirements:

- **SOCK-11.** Canonicalization keeps IPv6 scope IDs (F-305595).
- **ADM-3.** Rule 2 counts control handshakes against their IP (F-305585), and
  rule 5 fires when pending handshakes reach the threshold, as implemented.
- **PATH-2.** Lagged path events trigger a rebuild of the open path set
  (F-305586).
- **DIAL-4.** A whole-dial timeout covers the last staggered attempt (F-305593).
- **DIAL-5.** The 10-minute backoff applies to the node ID, not to each address
  (F-305587, F-305594).
- **CTRL-17, CTRL-22.** The handshake deadline defaults to 10 s and the Retry
  threshold to 8 (F-305590). Without them, spoofed Initials held every
  admission slot for 150 s and Zakura refused every honest inbound peer.
- **API-7.** Handshake tasks hold the endpoint weakly (F-305588), and
  `shutdown` drops its sockets while other handles live (F-305596).

## 17c. Changes in version 0.4

- **SOCK-12.** Added. Version 0.3 dropped Iroh's network-change handling on the
  premise that servers bind explicit addresses. The default `listen_addr` is
  `0.0.0.0:8234`, an unspecified address, and noq pins each path to the local
  address that first received its packets. Without SOCK-12, a node whose
  address changed kept sending from the vanished address until its
  connections idled out and it redialed. Iroh learned of changes from OS
  events; polling every 5 s needs no new dependency, because SOCK-10 already
  lists interfaces.

## 17d. Changes in version 0.6

Zakura dropped Iroh compatibility on 2026-10-07. Iroh compatibility was the
only reason to build on noq. noq lacks the GHSA-4w2j/qfwj and GHSA-hmxj fixes
that `quinn-proto` 0.11.19 ships, and depending on it meant maintaining a fork.
Version 0.6 builds on upstream `quinn-proto` with a Zakura-owned driver, and
adds three crates to `zakurad` instead of twenty. Version 0.5 (#1296) isn't
part of this version; its policies return later on the driver.

Deleted:

- **DEP-5.** `tools/iroh-interop/` is gone.
- **WIRE-3, WIRE-4.** `quinn-proto` has no multipath and no n0 NAT-traversal
  parameter.
- **CTRL-8.** `max_send_rate_bytes_per_second`: `quinn-proto` has no send-rate
  cap.
- **CTRL-15, CTRL-16, CTRL-30.** The path keepalive, the path idle timeout and
  the multipath path budget went with multipath.
- **PATH-1, PATH-2, PATH-5, PATH-6.** Path events and peer-opened paths went
  with multipath. PATH-3 keeps the migration ban check.
- **COMPAT-1, COMPAT-2, COMPAT-3, COMPAT-6.** Iroh interop and the n0 frames
  are gone.
- **SEC-5, SEC-7.** The peer-opened path test and the fork regression tests are
  gone. The PATH-3 relay test replaces SEC-5.
- **NOQ-1 to NOQ-5.** §15 now holds the `quinn-proto` policy (QP-1 to QP-4).

Added:

- **DEP-7.** The owned-`unsafe` budget for `getifaddrs` and the Linux UDP fast
  path, which replace `nix`, `memoffset` and `quinn-udp`.
- **WIRE-14.** No NEW_TOKEN frames.
- **SOCK-13.** The Linux fast path: GSO, GRO, packet info and the
  don't-fragment probe option.
- **§6a, DRV-1 to DRV-10.** The driver: an endpoint task per socket, a
  connection task per connection, a byte-bounded datagram queue with one
  allocation per datagram, ordered request-and-reply stream operations with
  64 KiB of write-ahead per stream, cancellation safety (including
  `open_bi` and `accept_bi`), read-driven flow control, drop-closes, local
  inputs ahead of datagrams, and RESET_STREAM in answer to STOP_SENDING.
- **API-9.** Runtime connection limits and the load snapshot, for DoS
  policies in the application.
- **ADM-11.** The connection table frees an entry only on `quinn-proto`'s
  drained event.
- **OBS-12.** Controller, driver and socket stats.
- **QP-1 to QP-4.** The `quinn-proto` dependency policy.
- **COMPAT-8 to COMPAT-12.** The extensibility rules (§13.1): hard breaks
  bump the ALPN, stream versions are negotiated, node records carry a signed
  extension area and skip undecodable bodies, control fields are
  append-only, and releases overlap their supported protocol versions.

Changed:

- **DEP-1.** Also forbids noq, `quinn`, `quinn-udp`, `ed25519-dalek`, `nix` and
  `memoffset`.
- **DEP-2, DEP-3, DEP-4.** List `quinn-proto` with `rustls-ring`, require
  crates.io 0.11.19 or later, and forbid git and `[patch]` pins.
- **ID-1, ID-6.** Ed25519 runs on `ed25519-zebra` with `curve25519-dalek` point
  checks on A and R, replacing `ed25519-dalek`'s `verify_strict`. `NodeId`
  construction skips the torsion check; signature verification runs it on A
  and R.
- **WIRE-1, WIRE-9, TLS-11.** Name `quinn-proto`.
- **WIRE-2.** The ALPN moves to `p2p-v2/3`, a wire break under COMPAT-4.
  Dialers offer every supported `p2p-v2/N`, and the negotiated ALPN selects
  the Zakura protocol version.
- **WIRE-13.** Lists the surviving wire rules.
- **SOCK-1, SOCK-3, SOCK-6, SOCK-8, SOCK-9, SOCK-10, SOCK-12.** Describe the
  owned socket layer and driver. SOCK-12 calls `local_address_changed` on each
  connection instead of noq's network-change hint.
- **ADM-1, ADM-2, ADM-5, ADM-6, ADM-8, ADM-10.** Map onto `quinn_proto::Endpoint`.
- **DIAL-7.** One path per connection.
- **CTRL-0, CTRL-1–CTRL-4, CTRL-11, CTRL-12, CTRL-14, CTRL-18–CTRL-20,
  CTRL-25, CTRL-31, CTRL-32, CTRL-40.** Name `quinn-proto` mappings. CTRL-3
  drops `bbr3`, because `quinn-proto`'s BBR is an older, experimental BBRv1.
- **PATH-3, PATH-4.** Rewritten for a single path. PATH-3 checks after each
  batch of input instead of only at the 10 s sample, and re-checks a moved
  path at each sample.
- **OBS-1.** Drops `zakura.quic.paths.peer_opened` and adds the socket, GSO,
  GRO and queue counters.
- **DRV-8, ADM-7, API-3, API-7.** The endpoint task serves housekeeping
  before the socket and both tasks yield between batches (V12 F-60). A failed
  handshake keeps its pending slot until its connection closes (F-62).
  `handle` runs before the pending count drops (F-42). `shutdown` aborts an
  endpoint task that misses the bound (F-63).
- **OBS-3.** Replaces `paths_open` with `bytes_in_flight` and
  `send_blocked_micros`, and adds the `conn` and `direction` join columns.
- **OBS-4.** `ConnStats` holds connection, congestion and driver stats.
- **API-2, API-4, API-5, API-6, API-7.** `connect` takes a list of ALPNs;
  `network_changes()`; an async
  `stats()`; the crate's own stream and error types; `quinn-proto` error types;
  shutdown waits for drain instead of `wait_idle`.
- **COMPAT-4.** Names `quinn-proto` codepoints.
- **SEC-1, SEC-3, SEC-6, SEC-8, PLAT-2.** Follow the identity, driver and
  socket changes.

## 17e. Changes in version 0.7

Deleted:

- **CTRL-25.** The `qlog_dir` key and the `zakura-quic` `qlog` cargo feature.
  Nothing used them, and the feature kept `qlog` and its dependencies in the
  lockfile. A config that sets `qlog_dir` now fails with an unknown-key error.

Changed:

- **DEP-3.** No longer allows the `quinn-proto` `qlog` feature.

## 17f. Changes in version 0.8

Added:

- **CTRL-26.** No setting tied the connection count to the transport memory
  that peers can fill, so 256 connections could hold 16 GiB of window credit
  at the defaults (V12 F-69). `peer_memory_budget_bytes` now caps the count,
  and the default `max_connections` drops from 256 to the 124 that the default
  budget admits.

## 17g. Changes in version 0.9

Added:

- **ADM-12.** The connection table had no cap. Handshakes and extra dial
  attempts sat outside Zakura's admission cap, and closed connections kept
  their stream buffers until `quinn-proto` drained them. A peer could fill a
  stream, fail the control handshake, free its admission slot and reconnect
  while the old buffers drained. In a test, 12 peers doing that left 66
  connections in the table. The endpoint now caps live connections across
  sockets, keeps a dial reserve inbound attempts can't take, and fails a dial
  at the cap with the new `ConnectError` variant `ConnectionLimit`.
  `QuicBindConfig` gains `max_connections`, `dial_reserve` and
  `max_closing_connections`, and `QuicEndpoint` gains `connection_count()`,
  `closing_connection_count()` and `has_dial_capacity()`.
- **ADM-13.** A closed connection releases its stream buffers, queues at most
  64 KiB of datagrams and moves to its own allowance, so draining never
  refuses an inbound peer. A full allowance makes later closes skip their
  drain. The noq-era draft of this cap proposed a separate draining
  allowance on the assumption that draining was cheap. `quinn-proto` keeps
  stream buffers through the drain, so the release is what makes it cheap
  here.

Changed:

- **ADM-3.** The endpoint applies ADM-12 after rules 3 and 5.
- **CTRL-26.** The budget now funds every live QUIC connection the transport
  may hold, `max_pending_handshakes` of headroom included, and closed
  connections hold no stream data. The default `max_connections` drops from
  124 to 92, and the exclusion list keeps only bookkeeping, allocator
  overhead and pending writes.

## 17h. Changes in version 0.10

Changed:

- **ADM-12.** Discovery dials reserve all their address attempts atomically
  below the inbound refusal threshold, leaving one inbound slot available.
  Previously four discovery records with eight unanswered addresses each
  could hold 32 live slots and refuse inbound peers until the dials timed out.
  Bootstrap and maintained dials retain access to the full connection cap.
- **API-2.** Adds `connect_discovery` and `has_discovery_capacity`.

## 17i. Changes in version 0.11

The driver now reaches sockets through a socket seam, so deterministic
simulation can run the real driver over an in-memory network. A socket
factory binds every socket, and the production factory keeps today's
behavior. Nothing new is public in this version.

Changed:

- **SOCK-3 to SOCK-5.** Buffer sizing, the clamp warning and the gauges apply
  only to sockets the production factory binds. An injected socket reports
  all-zero buffer sizes and sets no gauge.
- **SOCK-7.** The endpoint starts the kernel drop poller only for a socket
  with an inode, which an injected socket doesn't have.
- **SOCK-9.** The socket factory builds the replacement socket, so a rebind
  of an injected socket never reaches the OS. The 60 s window is measured on
  the runtime's monotonic clock instead of `std::time::Instant`, so virtual
  time decides it in a simulation.
- **SOCK-13.** The fast path belongs to the production socket type. An
  injected socket reports no GSO, sends one datagram per transmit, doesn't
  allow MTU discovery and never triggers the GSO probe.
- **§16.** Adds a test that runs an endpoint on injected sockets without any
  OS access.

## 17j. Changes in version 0.12

`QuicEndpoint::bind_with` takes a socket factory and the endpoint inputs, so
a deterministic simulation can give two runs the same randomness and get the
same datagrams. `bind` keeps every production source. The Retry token time
and the TLS certificate-check time aren't endpoint inputs. They come from the
runtime's UTC clock in a later version.

Changed:

- **API-2.** Adds `bind_with`, `EndpointInputs`, the socket seam types and
  the re-exports they need. The seam was crate-private in version 0.11.
- **TLS-9.** `bind_with` may replace the provider's random source and
  key-exchange groups. The cipher suites stay ring's defaults. ring's own
  key-exchange groups draw from `SystemRandom` directly, so a seeded random
  source alone doesn't fix the key shares.
- **ADM-10.** `bind_with` may take the Retry token key and the
  stateless-reset key as inputs. `bind` keeps random keys per startup.
- **§16.** Adds a test that `bind` injects nothing and that `bind_with` uses
  every input it takes.

## 17k. Changes in version 0.13

The driver reads its clocks through `zakura-rt`, the runtime layer that a
deterministic simulation controls. In production each `zakura-rt` name is the
tokio or std item the code used before, so behavior doesn't change.

Changed:

- **DEP-2.** Adds `zakura-rt`. The driver's monotonic clock and timers, the
  Retry token time and the TLS certificate-check time come from it. In a
  simulated run the two UTC readings follow the scenario clock, so Retry
  tokens and certificate checks never read the host clock. Tasks, channels
  and locks move onto `zakura-rt` in later changes.

## 17l. Changes in version 0.14

The replay tests for deterministic simulation are in place, so §16 records
them.

Changed:

- **§16.** Adds a test that a simulated Retry handshake and stream exchange
  replay byte for byte, in one process and across processes, and that each
  seeded input, the seed and the UTC origin change the bytes while host time
  doesn't.

## 17m. Changes in version 0.15

The application keeps some frames after it reads them. Credit holds count
those bytes against the receive window, so one window bounds unread and kept
bytes together.

Added:

- **API-10.** `RecvStream::hold_credit` and `CreditHold`.
- **§16.** Adds the credit-hold tests.

Changed:

- **API-5.** Lists `hold_credit`.
- **CTRL-6.** The range is 64 KiB – 1 GiB. The rule that the connection
  window is at least CTRL-5 is gone: a connection starts with its handshake
  window, and the application raises it once it knows which streams the
  connection carries.
- **CTRL-26.** The budget charges an admitted connection its raised window,
  the handshake window plus its negotiated streams' receive shares, and a
  connection in its handshake only the handshake and send windows. The
  default budget is 15 GiB.

## 17n. Changes in version 0.16

A peer that abandons a request stops its response stream with STOP_SENDING.
Before this version the application learned of the stop only at its next
write, so it kept doing the request's work and encoding its response (V12
F-499).

Changed:

- **API-5.** Adds `SendStream::stopped`.
- **DRV-9.** `SendStream::stopped` resolves with the code the task keeps.
  Each stream keeps its code in its own slot, so a stop wakes only that
  stream's waiters. With one shared map, each stop would wake every request
  worker on the connection, up to 1,024 of them. The task's writes and
  accepts read its own copy of the code, so they take no lock.
- **§16.** Adds the `stopped` test.

## 17o. Changes in version 0.17

`ring` already sits in the production graph for QUIC and TLS, and it signs
and verifies Ed25519. `ed25519-zebra` was a second Ed25519 implementation
used only here and for Sprout transactions, so `zakura-quic` drops it. Key
derivation and signing follow RFC 8032 in both, so every key file yields the
same `NodeId` and every signature is byte-identical.

Changed:

- **DEP-2.** Drops `ed25519-zebra`.
- **ID-3.** Records that `ring` does not zeroize the expanded key it builds
  for each signature. The stored seed still zeroizes on drop.
- **ID-6.** Step 3 verifies the cofactorless equation with `ring`. After the
  step 1 point checks, it accepts exactly the signatures the cofactored
  equation accepted, so the accepted set is unchanged. A differential test
  checks this against `ed25519-zebra`.

## 17p. Changes in version 0.18

Before this version inbound and outbound connections drew on one connection
cap and one control-handshake cap. Peers that dialed in could take every
slot, and then this node couldn't dial anyone, even the peers it chose for
eclipse resistance.

Changed:

- **ADM-3.** Inbound connections and inbound handshakes each get Zakura's
  cap less a quarter, rounded down but at least one slot once the cap is 2
  or more. That reserve stays for dials. Bitcoin Core, geth, reth and Zebra
  all bound inbound below the total in the same way.
- **§16.** Adds the inbound share test.

## 17q. Changes in version 0.19

Zakura counted every per-IP limit by exact address. A host with a /64,
which most IPv6 hosting gives each server, has 2^64 addresses, so it could
use a fresh one per identity and fill the node. Zebra counts a
global IPv6 /64 as one host, and the draft Zcash P2P QUIC ZIP calls a /64 a
reasonable default for IPv6 limits.

Two tradeoffs are deliberate. A host with several /64s still gets the per-IP
cap in each one. No coarser refuse tier backs it, because a fixed /48, /32
or IPv4 /24 cap either locks out honest nodes at big providers or is too
loose to stop a cheap allocation. The outbound reserve (ADM-3) keeps dials
free regardless, and eviction by netgroup is the planned control for a full
inbound pool. Second, providers that share one /64 across customers put
those customers in one bucket, so a co-tenant can hold that /64's slots on
a node. An operator can raise `max_connections_per_ip`. IPv4 also works
for them, except that a dial listing IPv6 first can win the DIAL-3 race and
then be refused at registration (tracked in #2255).

Changed:

- **API-3.** Adds `Acceptor::pending_group`.
- **ADM-1, ADM-7.** `pending_from_ip` and the pending count use that group.
- **ADM-3.** Zakura counts each IP by its admission host, a global unicast
  IPv6 address's /64 or the exact address otherwise, and its
  `pending_group` returns it.
- **§16.** Adds the `pending_group` and admission host tests.

## 17r. Changes in version 0.20

Version 0.18 bounded inbound peers in Zakura's handler but left the
transport's split alone. The transport refused inbound attempts at 108 live
connections and stopped discovery at 107, and both counts include every
direction. Inbound peers holding 68 connections and 24 stalled TLS
handshakes took 92 of those slots, which left discovery 15 instead of the
23-slot outbound share. With small caps, discovery could reach zero.

The handler's bound wasn't enough on its own either. Zakura drops a
connection's permits as soon as it closes it, for example after a bad
control hello, while the transport keeps the slot live until the close
finishes. A peer that finishes TLS and sends a bad hello, over and over, held
more live slots than the handler's shares.

Changed:

- **ADM-12.** `QuicBindConfig` gains `max_inbound_connections`. Inbound
  connections count against it from accept until they close, and an
  inbound attempt is refused at that cap as well as at the dial reserve.
  Discovery's ceiling leaves its spare inbound slot only while inbound is
  under its cap. Zakura sets the cap to its inbound connection and
  handshake shares (93 at the defaults), and its `dial_reserve` to the
  slots inbound can't hold, capped at one discovery record's 8 addresses
  (8, down from 16). Discovery then keeps the whole outbound share (23)
  with inbound full, and one maintained dial of a full record still fits
  the reserve. Endpoint startup refuses a remote bootstrap identity whose
  dial would make more address attempts than the reserve, since that dial
  could never start while inbound peers fill the table. The
  live and inbound counts share one atomic word, so discovery's ceiling
  can't race an inbound claim or close.
- **§16.** Adds the inbound cap, race, dial reserve and bootstrap address
  tests.

## 17s. Changes in version 0.21

A peer could repeat failed handshakes at no rate cost, and each one costs
the node about 3.5 ms of CPU. The first cadence shared one ledger across
validated and unvalidated sources. A spoofed Initial that carried only
`CONNECTION_CLOSE` was accepted, charged and closed at once with no refund,
so about 32 spoofed Initials a second locked an honest address out, and
spoofed sources from many addresses could fill the ledger and refuse
unrelated peers (zakura#2337 review, V12 F-766).

Changed:

- **ADM-3.** Adds the handshake cadence, with one ledger per source
  validation state. Only `Retry` answers an unvalidated source that runs
  out, so spoofed sources can't refuse a validated one.
- **ADM-13.** Caps a closed connection's drain at `SHUTDOWN_DRAIN`.
- **API-3.** Adds `Acceptor::cancel_admission` and
  `Acceptor::finish_admission`.
- **API-4.** Adds `Conn::source_validated`, so an acceptor can refund the
  ledger it charged once the attempt has become a connection.

## 17t. Changes in version 0.22

The handshake cadence bounded each address, but not the node: 124 addresses
in each ledger could start about 2,000 TLS handshakes a second. A registered
connection also refunded its token, so a peer that registered, closed and
reconnected started TLS handshakes at no cadence cost. The responder's
control deadline started after TLS, so an inbound attempt could hold a
handshake slot for the TLS deadline plus `control_timeout`.

Changed:

- **ADM-3.** Adds a node-wide bucket with a per-address reserve share to
  each cadence ledger, keeps both charges
  once TLS starts, and measures the responder's
  `control_timeout` from the endpoint's `Accept`.
- **API-4.** Adds `Conn::admitted_at`, so an acceptor can measure a
  whole-handshake deadline from admission.

## 17u. Changes in version 0.23

The handshake agreed on session keys with X25519 alone. Traffic recorded
today could be decrypted once a quantum computer can break X25519.

Changed:

- **TLS-9.** Adds X25519MLKEM768 ahead of ring's groups. ring stays the
  provider: rustls ships this group only with its aws-lc-rs provider, which
  builds a C library, and no pure-Rust provider supplies both the group
  and the QUIC packet keys `quinn-proto` needs. The group is built here
  from ring's X25519 and `libcrux-ml-kem`, and its combiner follows rustls'
  own. Both secrets go into the keys, so a break of ML-KEM, or a wrong
  answer from its code, can fail a handshake but can't make its keys weaker
  than X25519; a memory-safety fault in `libcrux-ml-kem`, which reads a
  peer's share before authentication, is not covered. A peer without
  the group connects on X25519, so there is no protocol version or
  configuration change, and nothing requires the group. Authentication
  stays Ed25519: this protects recorded traffic, not a handshake that a
  quantum computer attacks live.
- **DEP-2.** Adds `libcrux-ml-kem` with only its `mlkem768` feature. It is
  Rust with no C. Its build script also compiles its NEON code on aarch64
  and its AVX2 code on x86_64, written with `unsafe` CPU intrinsics, and it
  picks one at run time from the CPU's features. It takes its randomness
  from the caller, so a simulation seeds it like the X25519 secrets.
- **SEC-1, SEC-2.** Add the ML-KEM-768 known answers and the refused hybrid
  key shares.
- **ADM-1, API-3.** State what a two-datagram hello does. The dialer's hello
  now carries a 1,216-byte hybrid share next to its 32-byte X25519 share, so
  it no longer fits one 1,200-byte Initial datagram. Both datagrams leave in
  one flight, so a handshake without loss takes no more round trips; losing
  either datagram delays it until the dialer retransmits. A dial that isn't
  accepted is now decided, answered and counted once per datagram, and a
  hello that TLS rejects on its content now fails as a handshake.
  Suppressing the second answer would mean remembering answered attempts
  from sources nothing has validated, so the endpoint doesn't.
- **OBS-1.** Says the `zakura.quic.incoming.*` counters count each
  `Incoming`, so a two-datagram hello that isn't accepted counts twice.
- **§4.** The introduction no longer says the profile reproduces Iroh 1.1
  exactly: the key exchange now differs.
- **§16.** Adds the rows for ML-KEM-768, the hybrid group, its fallback to
  X25519, handshakes with the released crate, its seeded form and
  two-datagram admission.

## 17v. Changes in version 0.24

Code that verifies a signature or builds a TLS certificate needs the node's
Ed25519 public key, and code that names a peer needs its node ID. One type
served both, so nothing marked which uses depend on the ID being a key.
`NodeKey` now names the key. The wire, the text forms and every existing
`NodeId` are unchanged.

Changed:

- **ID-1.** Defines `NodeKey` as the Ed25519 public key and `NodeId` as the
  node's `NodeKey`. The construction checks are the same for both.
- **TLS-6 through TLS-8.** The client verifier takes the dialed `NodeId`
  and compares it with the ID derived from the server's credential. Both
  endpoints derive the peer's ID from the credential proved in TLS, through
  the same derivation.
- **API-1.** Adds `NodeKey`, `NodeId::key()` and
  `NodeSecretKey::public_key()`. `NodeId::verify_strict()` delegates
  to `NodeKey::verify_strict()`.
- **API-4.** Adds `Conn::remote_key()`, the key the peer proved in the TLS
  handshake.

## 17w. Changes in version 0.25

A node's ID was its Ed25519 public key, which tied the node's name to one
signature scheme, and the handshake agreed on keys with X25519 whenever a
peer lacked the hybrid group. This version makes the ID the hash of a short
list of tagged keys, proves that list in TLS, and requires the hybrid group.

The list holds each key as 32 bytes: an Ed25519 key as itself, a longer key
as its fingerprint. The TLS credential carries the full keys, so a verifier
can check signatures with them and derive the same list. A reader keeps
entries it doesn't understand, so a later release can add a key to a node
and this release still connects to it and agrees on its ID. A discovery
record carries the list, which stays small whatever keys a node holds.

The handshake is the one place a node is identified. A dial names a node
ID, and TLS refuses a server whose credential derives another; the
listener takes the dialer's ID from its credential. The control hello and
the upgrade prelude keep their 32-byte ID fields.

Every node's ID changes once, and so do bootstrap and peer entries, which
name nodes by ID. Key files don't change. Every `p2p-v2/4` node offers the
hybrid, so a classical fallback would protect no connection; a peer that
offers only classical groups is refused.

Added:

- **ID-8.** The key list and its one encoding.
- **ID-9.** The node ID as the personalised BLAKE2b-256 hash of the list.
- **ID-10.** Unknown entries are kept, hashed and relayed byte for byte.
- **ID-11.** A list with no supported entry is unverifiable, never malformed.
- **ID-12.** The credential, its full keys and their fingerprints.

Changed:

- **DEP-2.** Adds `blake2b_simd`, for ID-9 and ID-12.
- **ID-1.** A `NodeId` is 32 opaque bytes. The point checks apply to
  `NodeKey` only.
- **ID-2.** Peer entries name nodes by `NodeId` only.
- **ID-4.** A key file yields the same `NodeKey`; the `NodeId` follows ID-9.
- **ID-7.** A discovery record carries the key list.
- **TLS-3.** The raw public key is the credential under its own algorithm
  identifier.
- **TLS-4.** The signature is the credential's Ed25519 key's.
- **TLS-7, TLS-8.** Both ends derive the peer's ID from its credential.
- **TLS-9.** The hybrid is the only key-exchange group.
- **ADM-9.** The acceptor receives a proven `remote_id()`.
- **WIRE-2, §13.** The ALPN moves to `p2p-v2/4` and the Zakura protocol
  version to 4, a hard break under COMPAT-8 with no overlap with version 3.
- **API-1.** Adds `NodeKeyList`, `NodeCredential` and the credential a
  `NodeSecretKey` carries. Removes `NodeId::key()`, `NodeId::verify_strict()`
  and the conversion from a `NodeKey`: a node ID is a hash and holds no key.
  `NodeKey::node_id()` gives the ID of the one-key list. These break the
  crate's published API, so its version moves to 2.0.0.
- **API-4.** Adds `Conn::remote_key_list()`; `remote_key()` reads the
  credential.
- **§16.** The handshakes with the released 1.1.0 are retired: it can't
  speak `p2p-v2/4`. Rows for the refused classical peer and the credential
  checks replace them.
- **CTRL-26.** The node record cap grows by 105 bytes to hold a full key
  list, which raises an admitted connection's memory by 7,770 B, to
  141,945,123 B at the defaults.

## 17x. Changes in version 0.26

A handshake was signed with Ed25519 alone, which a quantum computer could
forge while the connection is being made. Every signature is now the
composite of Ed25519 and ML-DSA-44, and it verifies only if both halves do,
so forging one needs a break of both schemes. The ML-DSA key derives from
the existing seed, so key files don't change, but every node's credential
gains the key and every node ID changes again. Version 0.25 and this
version ship in the same release, so deployed IDs change once.

The listener's first flight grows to about 5.8 KB, within the 7.2 KB QUIC
lets it send before the dialer's address is validated, so the handshake
takes no extra round trip.

Added:

- **ID-13.** The ML-DSA-44 credential entry and the key's derivation.

Changed:

- **DEP-2.** Adds `libcrux-ml-dsa` with its `mldsa44` feature only. It
  shares its helper crates with `libcrux-ml-kem`, and adds only its
  build-time macro crate, `libcrux-macros`, which brings `syn` 3 beside the
  tree's `syn` 2.
- **API-1.** A `NodeSecretKey`'s credential holds both keys, and
  `with_credential` requires both. Removes `NodeKey::node_id()`: no node's
  ID derives from an Ed25519 key alone. Adds `ML_DSA_44_KEY_TAG`,
  `ML_DSA_44_KEY_BYTES`, `ML_DSA_44_SIGNATURE_BYTES` and
  `COMPOSITE_SIGNATURE_BYTES`.
- **ID-8, ID-12.** Tag 2 is ML-DSA-44, and its credential entry is exactly
  1,312 bytes.
- **TLS-4.** The only signature scheme is the composite, `0xFE44`.
- **ID-11.** A credential without both keys can't be authenticated.
- **§16.** Adds the composite's known answers, its refusals and the
  first-flight bound.

## 17y. Changes in version 0.27

Nothing showed which key exchange or signature a node's handshakes used, so
a node that fell back to classical cryptography, or a test network that
never reached the post-quantum code, looked the same as one that did. Two
counters now record each at the point it happens, and the Regtest end-to-end
run asserts them on every node that speaks P2P v2 (the node that upgrades
from the legacy protocol when its upgrade is required or live).

Changed:

- **OBS-1.** Adds `zakura.quic.tls.key_exchange`, labelled `group`, counted
  when the hybrid group completes an exchange in either role, or the
  dialer's X25519 half does on its fallback path, and `zakura.quic.tls.signature_verified`, labelled `scheme`, counted
  when a peer's composite handshake signature verifies. Refused exchanges
  and signatures aren't counted; `zakura.quic.handshake.failed` covers them.
- **OBS-2.** States that a label value comes from this node's own fixed set,
  which both new labels follow.
- **§16.** Adds the row for the two counters on each side of a handshake.

## 17z. Changes in version 0.28

The ML-DSA-44 half of the composite was tested only against itself, so a
misused library call, such as a dropped context, deterministic instead of
hedged signing, or a wrong key or signature encoding, would have gone
unnoticed as long as both ends made it. It is now checked against
published known answers from Project Wycheproof and NIST's ACVP, and
against bytes recorded once from RustCrypto's independent `ml-dsa`. No test
dependency is added: the recorded bytes are checked in, with how they were
made. A known answer for the whole composite is published for other
implementations. The wire format doesn't change.

Changed:

- **TLS-4.** Names the composite known-answer file.
- **§16.** Adds the rows for the ML-DSA-44 known answers, the recorded
  RustCrypto signatures and the composite known answer.

## 17aa. Changes in version 0.29

The handshake used NIST security category 3 and 2 parameters: ML-KEM-768
for the hybrid key exchange and ML-DSA-44 for the composite signature. Both
rest on lattice problems, and a quantum attack that gains even a modest
speedup against them would cut into those margins first.

The two halves need different margins. The key exchange protects
confidentiality: traffic recorded today stays secret only while ML-KEM
holds, possibly for decades. It moves to category 5, ML-KEM-1024. The
signature only has to resist forgery while a handshake runs, since a later
break can't forge a handshake that already happened. It moves to category 3,
ML-DSA-65. If ML-DSA weakens, a release replaces it with a new signature
and ALPN, as this one does, rather than carrying a second key in advance. The
classical halves, X25519 and Ed25519, are unchanged: they guard against a
flaw in the young post-quantum code, not against a quantum computer.

The ML-DSA key still derives from the node's seed, so key files don't
change, but every node ID changes again and the ALPN moves to `p2p-v2/5`.
Only our own fleet spoke `p2p-v2/4`.

A handshake moves about 17.5 KB in place of 12.5 KB. The listener's first
flight grows from about 5.8 KB to about 7.9 KB, past the 7.2 KB QUIC lets it
send before the dialer's address is validated, so a dial takes one more
round trip to complete. `docs/design/pq-handshake-parameters.md` measures the
sizes, the CPU cost and the added latency, and records why ML-DSA-87 and
ML-DSA-44 weren't chosen.

Changed:

- **DEP-2.** `libcrux-ml-kem` enables `mlkem1024` instead of `mlkem768`, and
  `libcrux-ml-dsa` enables `mldsa65` instead of `mldsa44`. The crate versions
  and the dependency graph don't change.
- **TLS-9.** The only group is X25519MLKEM1024 under the private-use code
  point 0xFE24, with the X25519MLKEM768 share layout and 1,600-byte shares.
  No standard pairs X25519 with ML-KEM-1024. The standard category 5 hybrid,
  SecP384r1MLKEM1024, would spend P-384 work on every unauthenticated hello,
  and its deterministic simulation would need a new P-384 dependency, since
  ring takes no injected randomness.
- **TLS-4.** The composite is Ed25519 + ML-DSA-65, `0xFE65`, 3,373 bytes,
  under the FIPS 204 context `Zakura TLS 1.3 Ed25519+ML-DSA-65 v1`. The
  composite known answer moves to `ed25519_mldsa65_kat.json`.
- **ID-8, ID-12, ID-13.** Tag 3 is ML-DSA-65, a 1,952-byte credential entry
  generated from a seed personalised `Zakura_MLDSA65v1`. Tag 2 is no longer
  defined, so a reader keeps it as an unknown entry (ID-10). Any other entry
  may still be up to 2,592 bytes, the size of an ML-DSA-87 key.
- **ID-11, API-1.** A credential needs the Ed25519 and ML-DSA-65 keys. The
  exported constants become `ML_DSA_65_KEY_TAG`, `ML_DSA_65_KEY_BYTES` and
  `ML_DSA_65_SIGNATURE_BYTES`.
- **ADM-1.** The hybrid hello still spans two Initial datagrams.
- **OBS-1.** The labels are `X25519MLKEM1024` and `ed25519_mldsa65`.
- **§13.** The ALPN moves to `p2p-v2/5`, a hard break under COMPAT-8.
- **SEC-1, SEC-2, §16.** The known answers move to ML-KEM-1024 and
  ML-DSA-65. The independent X25519MLKEM1024 answers come from RustCrypto
  `ml-kem` and graviola's X25519, since no TLS library speaks the group. The
  first-flight test now pins the one added round trip.

## 17ab. Changes in version 0.30

With ML-KEM-1024 and ML-DSA-65 (§17aa), the listener's first flight, about
7.9 KB, outgrew the 7.2 KB QUIC lets it send before it validates the
dialer's address, so every dial took two round trips. The dialer now sends
one more padded Initial datagram right after its hello, which raises the
allowance to 10.8 KB. The whole flight fits again, so a dial completes in
one round trip, measured from 2 to 250 ms RTT in the simulator. A
completed dial sends only 48 bytes more, since the padding stands in for an
acknowledgement the dialer would have padded anyway; a refused or unanswered
dial sends 1,200 more. The listener's flight has about 2.9 KB of headroom
under the new allowance. The signature schemes and the listener don't
change, so this isn't a wire break and the ALPN stays `p2p-v2/5`.

Added:

- **DIAL-8.** The padding datagram, and why a one-datagram hello gets none.

Changed:

- **ADM-1.** A hybrid dial's first flight is three datagrams, so a refused
  or retried dial is decided and answered three times, and a later
  datagram accepted alone holds a pending handshake until the deadline.
- **§16.** The first-flight test requires one round trip, and the admission
  tests count three datagrams. A new test pads a hello whose first send
  finds the send buffer full.

## 17ac. Changes in version 0.31

A node ID is the hash of the node's whole key list (ID-9), so a release
that gave nodes a key of a new signature scheme would change every node ID,
and every peer holding an earlier ID would fail to dial. Dropping the old
key later would change the IDs again. Version 0.29 answered a broken scheme
with a new node-ID stack and a new ALPN, which is a hard break each time.

This version makes adding and retiring a key compatible. A dial to a node's
earlier ID accepts its longer credential while the node signs with the keys
that ID names, the dialer follows the node to its new ID, and a credential
may carry a retired key as its fingerprint, which keeps the ID. These rules
ship inside the `p2p-v2/5` break, because the nodes of this release are the
old nodes of the first upgrade that needs them. A release without the rules
reads a longer credential on a dial to its new ID (ID-10), but refuses it
on a dial to the earlier ID, and refuses a credential with a marked entry
everywhere. No release
has spoken `p2p-v2/5` without them, so the ALPN doesn't move. The key list
still holds at most 4 entries, so discovery records don't change.

Added:

- **DIAL-9.** A dial that reaches its node under another ID is a move, not
  a failure. It closes before the control handshake if the dialer already
  sees the peer registered, and takes a slot only within the limits for
  the authenticated ID.
- **COMPAT-13.** What the release that adds a signature scheme does.

Changed:

- **DIAL-1.** A dial to an ID the local credential proves is a self-dial.
- **ID-9.** A node that adds entries stays reachable by its earlier ID.
- **ID-12.** Fingerprint-only entries, marked by the top bit of the length.
- **TLS-4.** A signing key given as a fingerprint can't authenticate, and
  no other entry takes part in the signature check.
- **TLS-7.** The dialed ID may name a list of the credential's entries that
  includes the signing keys, not only the whole list.
- **TLS-8, API-4.** Adds `Conn::dialed_id()`.
- **API-1.** Adds `CredentialKey` and
  `NodeCredential::with_fingerprint_only`.
- **SEC-2.** The identity refusal follows TLS-7, and a signing key given as
  a fingerprint is refused.
- **§16.** Tests for the earlier-ID dial and its refusals, fingerprint-only
  entries, the largest credential's handshake, and the dialer's handling of
  a moved node.

## 17ad. Changes in version 0.32

A discovery record is signed with Ed25519 alone, and a node refuses a
record body above a fixed cap. Version 0.31 left that cap at the size of a
record's fields, so a later release could not add a post-quantum signature
to a record without every node of this release dropping it. This version
raises the cap by 7,896 bytes, the room for two extensions that hold an
SLH-DSA-128s key and signature, which an ML-DSA key and signature of any
level also fit. Nothing reads or writes such a signature yet. No release
has spoken `p2p-v2/5` with the smaller cap, so the ALPN doesn't move.

Changed:

- **CTRL-26.** A record may be 8,649 bytes, not 753, which raises
  discovery's receive share and so an admitted connection's memory by
  584,304 B, to 146,789,267 B at the defaults. The default
  `peer_memory_budget_bytes` of 17 GiB can fund 107 connections at Mainnet
  defaults, not 108, and still funds the default connection count of 102.
- **COMPAT-13.** States what the room is for and what the release that
  uses it has to do.

## 17ae. Changes in version 0.33

Version 0.31 let a dial follow a node from its earlier ID to its new one,
and left two places that still matched a node ID exactly: a pinned
`network.unconditional_peers` entry and a mining gateway's held place. Both
stopped working for a node that added a key. A connection reported one ID,
the hash of the peer's whole credential, and the earlier-ID check ran only
on a dial, against the one dialed ID.

A connection now reports every earlier ID its peer proved, in both
directions, and those two places use the report. Nothing on the wire
changes: no node ID, no record and no ALPN. A release can take this at any
time before the one that adds a signature scheme.

Added:

- **DIAL-10.** A pin and a gateway's held place follow a node to its new ID
  on the proof its connection gave. Two connected nodes that answer for one
  gateway hold no place.

Changed:

- **TLS-8, API-4.** Adds `Conn::remote_earlier_ids()`, from the enumeration
  the TLS-7 check uses.
- **API-1.** Adds `MAX_EARLIER_NODE_IDS`.
- **DIAL-9.** A dial to a gateway's earlier ID keeps the held place under
  the ID the node answers with. The limit that closes a dial before its
  control handshake now covers a node that didn't prove the gateway's ID
  and a proof that makes a gateway ambiguous. The two cases it listed as
  not covered are DIAL-10.
- **COMPAT-13.** Names DIAL-10 among what this release already does.
- **§16.** Tests for the report in both directions, and for pins and
  gateway places that follow a moved node.

## 17af. Changes in version 0.34

Every key a node ever adds keeps an entry in its key list, a retired key as
its fingerprint, so the cap of 4 entries let a node ID's line take two keys
beyond the two of this release before a hard break. This version raises
the cap to 32. Two things were sized by the cap and are settled here.
Version 0.31's rule for a dial to an earlier ID tried every list of the
credential's entries, which doubles with each entry, so the rule now names
only prefixes. And a credential of 32 long keys would not fit a handshake
flight, so the credential keeps the byte limit it had and is no longer
bounded by its entry count alone. No release has spoken `p2p-v2/5` with
the earlier rules, and a node with this release's two-entry list has the
same encodings and node ID, so the ALPN doesn't move.

Changed:

- **ID-8.** A list holds up to 32 entries and 1,089 bytes. A node adds a
  key only under a tag above those it holds.
- **ID-9.** The earlier IDs a node stays reachable by are those of its
  list's prefixes.
- **ID-12.** A credential is at most 10,385 bytes, stated as its own limit.
- **TLS-7.** The dialed ID names a prefix of the credential's key list, not
  any list of its entries. The check costs one hash per entry.
- **DIAL-1.** The IDs that name the local node are those prefixes.
- **CTRL-26.** A record carries the whole key list, so the largest record
  grows by 952 bytes, to 9,601, which raises discovery's receive share and
  so an admitted connection's memory by 70,448 B, to 146,859,715 B at the
  defaults. The default `peer_memory_budget_bytes` of 17 GiB still funds
  107 connections at Mainnet defaults.
- **COMPAT-13.** The room is 30 more keys, the tag order every later
  release keeps, and the credential's byte limit. Notes the cost of a long
  credential when the listener's first datagram is lost.
- **SEC-2.** The identity refusal names prefixes, and a credential past
  either limit is refused.
- **§16.** Tests for the prefix rule and the lists it no longer accepts,
  the 32-entry limits, the credential's byte limit, and the largest
  credential's handshake with and without loss.

## 17ag. Changes in version 0.35

A discovery record was signed with Ed25519 alone, which a quantum computer
could forge. Version 0.32 kept room in a record for a post-quantum
signature and left it to a later release to add one. That release would
have had to run a transition: nodes of this release would accept a record
with or without the new signature, and whoever could forge the Ed25519
signature could strip it. No release has spoken `p2p-v2/5` yet, so this
version signs every record with the node's ML-DSA-65 key from the first
`p2p-v2/5` release and requires the signature, with no transition and
nothing to strip. The ALPN doesn't move, and no limit changes: the key and
the signature fit the room version 0.32 kept.

This is a prototype under evaluation. COMPAT-13 states what it makes
permanent: the room no longer holds a second post-quantum key and
signature, so replacing ML-DSA-65 in records becomes a hard break.

Builds of main since version 0.29 speak `p2p-v2/5` and sign records with
Ed25519 alone. A node with this change completes a handshake with such a
build and then refuses its `Hello`, and that build can't decode this
change's larger record, so each disconnects the other. A fleet that runs
main moves to this change in one pass.

Changed:

- **ID-7.** A record carries the author's ML-DSA-65 key and an ML-DSA-65
  signature as its last two extensions, under a context of its own, and a
  reader requires both signatures.
- **ID-8.** A record carries the tag-3 key in full beside the list.
- **ID-11.** A list without the Ed25519 or the ML-DSA-65 entry is
  unverifiable, and its record is dropped before any signature is checked.
- **ID-13.** The node's ML-DSA-65 key signs records as well as handshakes.
- **API-1.** Adds `NodeSecretKey::sign_record_ml_dsa_65`,
  `verify_record_ml_dsa_65` and `NodeKeyList::contains_tag`.
- **COMPAT-10.** New record contents go before the key and the signature.
- **COMPAT-13.** What a later release must do with a record now, and why
  replacing ML-DSA-65 in records is a hard break.
- **§16.** Tests for the record signature's known answers, its refusals,
  unknown extensions and each import path.

## 17ah. Changes in version 0.36

BPv1 used to be opt-in, so the default connection cost left out its two
receive shares. It now runs by default on every stack that runs v2, so a
default connection negotiates BPv1's control share (512 KiB) and data share
(8 MiB) as well. At 17 GiB the default budget would fund 100 connections on
Regtest, not the default 102.

Changed:

- **CTRL-26.** An admitted connection holds 155,772,611 B at the defaults on
  Mainnet and Testnet, and 157,866,221 B on Regtest. The default
  `peer_memory_budget_bytes` is 18 GiB, Regtest's need for 102 connections
  (18,518,273,646 B) rounded up to a whole GiB. It funds 108 connections at
  Mainnet defaults.

## 17ai. Changes in version 0.37

Under `quinn-proto`'s default initial congestion window (~12 KiB), a new
connection opens with a small CWND that CUBIC only grows when bytes in flight
cross its application-limited threshold. BPv1 spreads a 2 MiB block across
peers in short bursts of 1–2 parts (~31.5–63 KiB per peer), which leaves
CUBIC application-limited once CWND reaches roughly 65–96 KiB; fresh
connections stay stalled there for tens of minutes and serialize every 2 MiB
hop over extra round trips. Setting the default initial congestion window to
512 KiB eliminates this cold-start trap while staying well below the 16 MiB
ceiling and without raising congestion events in paired 80-node 2 MiB fleet
trials.

Changed:

- **CTRL-4.** `initial_window_bytes` now defaults to `524,288` (512 KiB)
  instead of `quinn-proto`'s controller default.
- **COMPAT-13.** At the 512 KiB default initial window, a listener with the
  largest credential also recovers when the datagram that starts its
  ServerHello is lost; the bounded deadline fallback still holds when
  `initial_window_bytes` is unset (`None`).
- **§16.** Tests for the 512 KiB default on Cubic and NewReno, explicit
  overrides, `None` falling back to `quinn-proto`'s default, and lost
  ServerHello recovery at the default window versus bounded timeout when
  unset.

## 17aj. Changes in version 0.38

Block sync's `Status` now follows header sync's cadence, at most one a
second with a capacity of 602, so a new tip reaches peers without waiting
for a refill. Its receive share grows by 580 × 53 B, 30,740 B per
connection.

Changed:

- **CTRL-26.** An admitted connection holds 155,803,351 B at the defaults on
  Mainnet and Testnet, and 157,896,961 B on Regtest. The default
  `peer_memory_budget_bytes` stays 18 GiB, which covers Regtest's need for
  102 connections (18,521,409,126 B). It still funds 108 connections at
  Mainnet defaults.

## 17ak. Changes in version 0.39

`quinn-proto` 0.11's `Cubic` measures the congestion-avoidance epoch from the
last congestion event in wall-clock time. Zakura's connections sit idle for
10–75 s between blocks. By the next block, the epoch has run far past `K`, so
`W_cubic` is many times the window and every ACK adds a full datagram: the
window doubles each round trip inside congestion avoidance until the burst
loses packets again. On the 80-node 8 MB fleet trials of 2026-11-30, links
that had lost packets before lost 5–9 times more packets per MB than lossless
links, and a 10–20 s idle gap raised their loss per MB by 41–54%. QP-4 rules
out a fork, so `zakura-quic` implements CUBIC itself.

Changed:

- **CTRL-3.** `cubic` names `zakura-quic`'s RFC 9438 controller. When an
  ACK batch leaves nothing in flight, the next ACK moves the epoch start
  forward by the time from draining the path to sending the next acknowledged
  packet. Application-limited ACKs also exclude the time since the last ACK
  (RFC 9438 §5.8). It caps the target window at 1.5 × the window
  (§4.2), grows the Reno-friendly estimate per ACKed byte (§4.3), applies
  fast convergence (§4.7), and follows RFC 9002 for slow start, recovery and
  persistent congestion.
- **CTRL-41.** The optional `min_window_bytes` limits how far loss can reduce
  the window. Loss below this floor keeps the current window.
- **§16.** Tests for the epoch shift, the growth caps, regrowth past the last
  maximum and the floor.

## 17al. Changes in version 0.40

`zakura-quic` exposed `set_priority`, but `zakura-network` never called it.
Every stream ran at `quinn-proto`'s default priority 0, so BPv1 parts shared
each congestion window round-robin with tx relay, block sync and header sync.
On the 80-node 8 MB fleet trials of 2026-11-30, non-BPv1 traffic was 48.7% of
QUIC bytes (54.77 GB), and 94.7% of QUIC traffic ran in intervals that
overlapped a block's propagation. The BPv1 spec already requires control to
outrank data.

Changed:

- **CTRL-40.** `zakura-network` sets each admitted stream's declared
  priority. BPv1 control and data and header sync run above the bulk
  services, which stay at 0.
- **API-5.** `SendStream::priority` returns the priority the handle last set.
- **§16.** Tests for the declared order and for the priority of an admitted
  stream.

## 17am. Changes in version 0.41

`zakura-network` holds the receive credit of each frame it admits until the
service handles the frame, so each frame read ends with one release. The
connection task grew `quinn-proto`'s receive window on every drive loop that
saw a release. `quinn-proto` 0.11 queues a MAX_DATA frame for every grow, so
the receiver sent up to one ack-eliciting packet per frame it read. On the
80-node 8 MB fleet trials of 2026-11-30, the fleet sent 104k–267k `Have`
frames per block, and a block's T90 latency followed its `Have` count
(r = 0.80–0.89).

Changed:

- **API-10.** A grow smaller than an eighth of the window waits up to 10 ms
  for more releases, unless `quinn-proto`'s window is down to half. Shrinks
  still apply at once, so the hold bound is unchanged.
- **§16.** Tests that per-frame releases coalesce into one MAX_DATA frame at
  the timer, and that large grows, shrinks and new limits apply at once.

## 17an. Changes in version 0.42

The first `EIO` on a segmented send turned GSO off for the socket's life and
dropped the whole batch, up to 10 datagrams. One transient device error
therefore cost every later burst on that socket its send offload, and every
`EIO` cost the connection a congestion event.

Changed:

- **SOCK-13.** An `EIO` on a segmented send retries each datagram
  unsegmented through the same `sendmsg` path. Three such failures in a
  row turn GSO off for good.
- **OBS-1.** `zakura.quic.socket.gso_eio` counts segmented sends that failed
  with `EIO`.
- **§16.** Tests for the retry, the three-failure limit, the reset after a
  success, and `WouldBlock` during the retry.

## 17ao. Changes in version 0.43

The endpoint task read each datagram or GRO batch with its own `recvmsg`
call, at most 32 per wakeup. GRO can't merge datagrams from different
senders, so during a block burst from 50–79 peers each call returned about
one datagram. On the 80-node 8 MB fleet trials of 2026-11-25, a receiver
facing 58 senders dropped to 2.6 MB/s of ingress with a 480 ms stall inside
one data center.

Changed:

- **SOCK-13.** Linux receives with `recvmmsg`, up to 32 messages per call.
  Other platforms and injected sockets keep one message per call through
  `UdpIo::try_recv_batch`'s default.
- **DRV-8.** One wakeup routes at most 64 messages. A `recvmmsg` call saves
  31 of 32 system calls, which cost about as much as the routing, so a
  wakeup of 64 takes about as long as 32 did. A socket that returns one
  message per call still stops at 32 calls.
- **DEP-7.** The `mod linux` budget grows to ~480 lines and ~14 `unsafe`
  sites for the `recvmmsg` call.
- **OBS-1.** `recv_calls` counts calls that returned a datagram.
- **§16.** Tests for the Linux batch and the default batch.

## 17ap. Changes in version 0.44

`read` and `read_exact` asked the connection task for at least 4 KiB. A
reader of small frames, such as BPv1 `Have`s, therefore sent one request to
the connection task, and waited for its reply, per 4 KiB of frames. A block
burst brings each receiver thousands of such frames.

Changed:

- **DRV-6.** The read-ahead is 64 KiB. A frame-header read still leaves a
  larger body in `quinn-proto` under the peer's flow control.
- **API-10.** A hold that reaches the task after its bytes were read can
  over-grant by at most 64 KiB per stream, up from 4 KiB.
- **CTRL-26.** Each stream's read-ahead is resident memory on top of the
  budget.
- **§16.** A test that a 64 KiB run of small frames comes from one request.

## 17aq. Changes in version 0.45

`quinn-proto` took every write up to the 32 MiB send window (CTRL-7), the
peer's flow control permitting. The congestion window, about 280 KiB on the
fleet, was the only limit on what left. A BPv1 sender's queued parts therefore
left its cancellable queue within a millisecond and waited unsent in
`quinn-proto`, where a later `StripeDone` or `Have` couldn't remove them. In
the 2026-12-01 80-node 8 MB control run, receivers dropped 258,461 parts that
arrived after their stripe was done, about 17 GB.

Changed:

- **CTRL-42.** The optional `unsent_low_watermark_bytes` sets the send window
  to the congestion window plus the watermark before each batch of events.
  The congestion window, not the bytes in flight, sets the base: the task
  reads bytes in flight only after each ACK batch, so between ACKs a base of
  bytes in flight would cap a burst's first round trip at the watermark.
- **CTRL-7.** With CTRL-42 set, `send_window_bytes` caps the gated window.
- **CTRL-40.** `quinn-proto` reports streams blocked on the send window
  last-blocked first, and with a small window the first writer takes all the
  room. The task now resumes them highest priority first.
- **§16.** Tests for the gate and for the resume order.

`quinn-proto` needs no change: `Connection::set_send_window` and the
controller's window are public.

## 17ar. Changes in version 0.46

Zakura nodes no longer carry legacy gossip or legacy requests over v2
streams. A node no longer registers stream kinds 2 and 3 or advertises
capability bit 0, so a default connection negotiates neither kind's receive
share. Those shares were 2 MiB and 17 MiB, 19,922,944 B in all. A peer that
opens kind 2 or 3 gets the unknown-stream reset.

Changed:

- **CTRL-26.** An admitted connection holds 135,880,407 B at the defaults on
  Mainnet and Testnet, and 137,974,017 B on Regtest. The default
  `peer_memory_budget_bytes` is 16 GiB, Regtest's need for 102 connections
  (16,489,268,838 B) rounded up to a whole GiB. It funds 108 connections at
  Mainnet defaults.

## 17as. Changes in version 0.47

A dual-stack node whose upgrade dial could never complete, for example
because a firewall dropped UDP, waited up to 15 s for the native connection
inside a 3 s legacy handshake. The handshake timed out and dropped the
working TCP connection too, so two such nodes never connected. Each end's
hand-off now gives up 200 ms before the handshake timeout, with an outbound
TCP connect counted against it, and keeps the legacy connection. An
initiator whose hand-off gave up still keeps a connection its upgrade dial
registers before the in-flight attempt's bound, in case the responder closed
TCP first.

Changed:

- **COMPAT-7.** A dual node's handshake returns the legacy connection when
  the upgrade's native connection hasn't registered before the handshake
  would time out, not only after an ALPN mismatch.
- **ADM-12.** A hand-off that can't start while inbound is full keeps the
  legacy connection instead of timing out its handshake.
- **§16.** The COMPAT-7 conformance row also covers a native dial that can't
  connect.

## 17at. Changes in version 0.48

An 8 MB BPv1 part of 65,831 bytes stalled each writer on a 64 KiB
write-ahead. A 256 KiB write-ahead lets a writer queue several parts. It
also lets a peer that stops reading take 192 KiB more of a stream's output
before a write waits, which breaks the output bounds and stall checks of
services that count a returned write as written. So each stream chooses:
the default stays 64 KiB, and BPv1's data stream raises it. Every
transmit also locked the socket cell to read the current socket. Connection
tasks now keep a handle and refresh it only when the socket's generation
changes. A GSO fallback that the socket blocked part-way dropped the
datagrams it hadn't sent yet, and QUIC then retransmitted them as loss.

Changed:

- **DRV-4.** Each stream has its own write-ahead: 64 KiB
  (`WRITE_AHEAD_BYTES`) by default, up to 256 KiB (`MAX_WRITE_AHEAD_BYTES`).
- **API-5.** `SendStream::set_write_ahead` and `SendStream::write_ahead`.
- **SOCK-9.** The endpoint task and connection tasks keep a handle to the
  current socket and drop it on a generation change. The last handle's drop
  closes the socket and wakes the rebind, which no longer polls each
  millisecond. The rebind always waits for that wake-up (V12 F-1006).
- **SOCK-13.** A retried datagram the socket refuses with `WouldBlock` ends
  the send with an error that names the bytes already sent. The connection
  counts them as sent and keeps the rest instead of dropping it. Once GSO is
  off, the kept rest skips the segmented try.
- **OBS-1.** `send_dropped` no longer counts a refused GSO retry. New
  metrics: `zakura.quic.socket.send_wouldblock` and
  `zakura.quic.socket.max_burst_datagrams`, labelled by socket family.
- **API-7.** Step 4 waits up to 1 s for connection tasks to drop their
  socket handles before `shutdown` answers, and the abort bound grows by
  that second.
- **API-9.** `ConnLoad` holds `path_sent_packets` and `path_lost_packets`,
  counted over the connection's life.
- **§16.** The GSO fallback row covers a retry the socket blocks part-way.
  New rows: a per-stream write-ahead, and a rebind that waits for the old
  socket to close.

## 17au. Changes in version 0.49

`peer_memory_budget_bytes` sized every connection for worst-case windows, so
an idle peer held as much memory as a busy one, and the budget bounded only
QUIC flow-control credit. Version 0.49 replaces it with one node-wide
`[memory]` budget and a lease pool. An idle peer holds only its bases,
receive credit follows the node's requests, and send windows follow the
congestion window.

Removed:

- **§9.1.** `peer_memory_budget_bytes`. A config that sets it still loads,
  the value is ignored, and startup warns that `[memory] budget` replaces it.

Changed:

- **ADM-12.** The transport cap is the admitted-connection ceiling, the
  ordinary cap `N` plus ten gateway places, plus `max_pending_handshakes`.
  `N` is `max_connections` (256 when unset), lowered to the connections the
  memory plan funds. The pool's `Sessions` consumer decides how many of
  those connections memory funds.
- **§9.1, CTRL-26.** `max_connections` becomes an optional ceiling. A
  pending handshake holds 128 KiB of windows. Admission leases each
  connection's bases, requests lease their receive credit, and send windows
  grow toward `2 × cwnd`. Block sync's commit window sets the `Consensus`
  reserve, 512 MiB. With BPv1 on, the `Propagation` reserve covers
  what BPv1 retains, and each BPv1 session funds its own base. A raised
  setting that can exceed the budget warns at startup. A budget below demand
  can cost a peer throughput, and never faults or penalizes it.
- **API-9, §16.** `ConnLoad` adds `cwnd`, `accepted_send_bytes`,
  `limits_applied` and `receive_credit_excess`. `set_limits` returns its
  sequence number. The connection task absorbs shrink debt before it grows
  a window, and keeps the window it gives `quinn-proto` at or above a
  floor, so debt that `quinn-proto` already repaid can't stall the peer.
- **CTRL-42.** The unsent-bytes gate caps at the connection's leased
  send window, which CTRL-7 caps.

## 17av. Changes in version 0.50

A connection task sent each waiting receive-window grow after 10 ms, so a
connection that read a frame now and then sent a MAX_DATA packet for almost
every frame. The peer acknowledged that packet, and its loss cut the
congestion window. With 79 simulated connections that each carried 20 small
frames per second in both directions, MAX_DATA packets were 20% of the
datagrams.

Changed:

- **API-10.** A grow smaller than an eighth of the window waits for more
  releases with no time limit, unless `quinn-proto`'s window is down to half.
  `CREDIT_FLUSH_DELAY` is gone. Shrinks and new limits still apply at once,
  so the hold bound is unchanged.
- **§16.** The API-10 row covers a peer that uses all its credit while a grow
  waits.

## 17aw. Changes in version 0.51

A connection between blocks carries a few packets per round trip, so almost
no ACK may grow its window, while every loss cuts the window to 0.7 of its
size. On an 80-node 32 MB fleet run of 2026-12-23, a connection saw a loss
every one to ten minutes, and the median window on some nodes was 192 KiB,
below the 512 KiB initial window. The pacer sends 1.25 windows per round
trip, so a small window delays a block's first message. RFC 9438 §4.6 names
this problem and points to RFC 7661.

`quinn-proto` also judges whether the sender is application-limited when an
ACK arrives. A burst that fits the window has left by then, so its ACKs never
grew the window, however much of it the burst used.

With a 100 ms round trip and one loss every ten blocks, a simulated 274 KiB
message took 350 ms after 80 blocks before the change and 141 ms after it. A
70 KiB message took 82 ms before and 65 ms after.

Changed:

- **CTRL-3.** `cubic` tracks RFC 7661's `pipeACK`, the most bytes
  acknowledged within one round trip of the last max(3 × RTT, 1 s). While
  `pipeACK` is at least half the window, ACKs grow the window by CUBIC's
  rules and count toward its epoch. A window that stays unvalidated for 60 s
  becomes the larger of its half and the initial window. RFC 7661 allows up
  to five minutes, which on that fleet rarely passes without a loss. A loss
  clears both measurements. The reduction on loss stays RFC 9438 §4.6's 0.7,
  which that section allows, instead of RFC 7661 §4.4.1's.
- **§16.** The CUBIC row covers both rules.

## 17ax. Changes in version 0.52

`quinn-proto`'s pacer refills a bucket that holds about 2 ms of sending, and
its deadline is the moment the bucket is full. Tokio rounds a deadline up to
its next millisecond, and the task may then wait for a worker. The bucket
gains nothing past its deadline, so a burst went out slower than the pacer's
1.25 windows per round trip.

Over loopback sockets with a relay that delays each datagram by 50 ms, a 274
KiB message took 109 ms before the change and 91–94 ms after it, at a 512 KiB
window. A 70 KiB message took 63 ms before and 60 ms after. Both versions sent
the 200 datagrams of a 274 KiB message in 25–27 calls. The pacer still decides
how much each wakeup sends.

Changed:

- **DRV-2.** The task wakes 1 ms before a deadline that the pacer set, but no
  sooner than 0.5 ms from now.

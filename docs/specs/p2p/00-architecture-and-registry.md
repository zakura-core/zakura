# 00 — Architecture and registry specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/00](../../design/p2p/00-architecture-and-registry.md).

The key words MUST, MUST NOT, SHOULD, SHOULD NOT and MAY are to be interpreted as described in RFC 2119 and RFC 8174 when, and only when, they appear in upper case.
The same rule applies to every specification in this set.

## 1. Scope

This document defines:

- the terms that every specification in this set uses (§2);
- the layers of the v2 stack and the specification that covers each layer (§3);
- the operating modes that select the legacy stack, the v2 stack, or both (§3.3);
- the allocation registry for protocol identifiers: ALPN, capability bits, stream kinds, local send priorities, discovery service IDs, legacy service bits and the shipped message index (§4);
- the rules for state scope that every service follows (§5);
- the interactions between services (§6);
- the close model and the index of close-row families (§7).

It does not define any message.
Each message belongs to the specification of the layer or service that sends it.

## 2. Terms

These terms apply in every specification of this set.
This table is the only definition of a term that more than one specification uses.
When a term needs a full section to define, the row gives a short definition and names the section.
A specification that needs a term only for itself defines it in its own Terms section.
Another specification may use such a term only in a sentence or table row that links to the specification that defines it.
A specification may give an ordinary word, such as "window" or "slot", a narrower sense in its own Terms section. That sense applies only in that specification.

| Term | Definition |
|---|---|
| node | A running Zakura process with one identity. |
| peer | A remote node that the local node has a connection with, or tries to connect to. |
| v2 stack | The P2P stack that these specifications describe, as opposed to the legacy stack. `network.p2p_stack` selects the stacks a node runs (§3.3). |
| native | On the v2 stack. A native connection, dial or peer is one on the v2 stack, as opposed to a legacy TCP connection. |
| legacy stack | The Zcash TCP P2P stack that predates the v2 stack. A node runs it instead of the v2 stack or beside it (§3.3). |
| key list | The ordered list of (key tag, 32-byte value) entries that identifies a node: public keys and key fingerprints. Its hash is the `NodeId` ([01](01-quic-transport-and-identity.md), section "Key list"). |
| key fingerprint | A 32-byte BLAKE2b-256 hash that stands for a public key in a key list ([01](01-quic-transport-and-identity.md), section "Key fingerprint"). |
| key tag | A nonzero `u16` that names a key's algorithm. Tags order the entries of a key list ([01](01-quic-transport-and-identity.md), section "Key list"). |
| signing tags | The key tags whose keys sign the TLS handshake: `1` (Ed25519) and `3` (ML-DSA-65) ([01](01-quic-transport-and-identity.md), section "Earlier `NodeId`s"). |
| node secret | The 32-byte Ed25519 private key (RFC 8032 §5.1.5) from which a node derives all its keys ([01](01-quic-transport-and-identity.md), section "Keys"). |
| `NodeId` | The 32-byte identifier of a node: the BLAKE2b-256 hash of its key list ([01](01-quic-transport-and-identity.md), section "`NodeId`"). |
| strict Ed25519 verification | Ed25519 signature verification that rejects non-canonical encodings and small-order or mixed-order points ([01](01-quic-transport-and-identity.md), section "Keys"). |
| connection | One authenticated QUIC connection between two nodes. |
| closing connection | A connection that has sent or received CONNECTION_CLOSE and waits out its draining period (RFC 9000 §10.2). |
| registered connection, registered peer | A connection that the node has recorded under the peer's `NodeId` after the control handshake and the registration checks, and the peer at its other end. The record ends when the node stops serving the connection ([02](02-handshake-sessions-and-regulation.md), section "Registration and duplicates"). |
| initiator, responder | The node that opened the connection, and the node that accepted it. |
| requester, responder (of a request) | The node that sends a request, and the node that answers it. Either end of a connection can take either part. Sections on requests, responses and commitments use "responder" in this sense. |
| collision winner | The endpoint whose `NodeId` is smaller when the two 32-byte values are compared as unsigned byte strings ([02](02-handshake-sessions-and-regulation.md), section "Open modes"). |
| dial | One request to connect to a peer at a list of addresses. |
| dial attempt | One QUIC handshake towards one address of a dial. |
| connection attempt | The state a responder creates for the first Initial datagram that matches no connection. |
| QUIC-level admission | The responder's decision to accept, refuse, retry or ignore a connection attempt before any TLS work ([01](01-quic-transport-and-identity.md), section "QUIC-level admission"). |
| admission hook | The interface through which the application that embeds the transport takes part in QUIC-level admission ([01](01-quic-transport-and-identity.md)). [02](02-handshake-sessions-and-regulation.md) defines Zakura's admission hook. |
| maintained dial | A native dial that the node redials until it gives up, as the upgrade dial of a dual-stack node does ([09](09-node-integration-and-dual-stack.md)). Unlike a discovery dial, it may take the dial reserve. |
| upgrade dial | The maintained native dial that the initiator of a legacy TCP connection starts for an upgrade handoff ([09](09-node-integration-and-dual-stack.md), section "Upgrade dial"). |
| discovery dial | A dial that discovery's candidate dialer starts, in its preferred pass or its ordinary pass ([03](03-reactor-discovery.md), section "Dialing"). It uses the discovery ceiling of [01](01-quic-transport-and-identity.md), section "QUIC connection slots and pending handshakes", so it cannot take the dial reserve. Bootstrap dials and maintained dials are not discovery dials. |
| earlier `NodeId` | The `NodeId` of a proper prefix of a node's key list that still holds both signing tags ([01](01-quic-transport-and-identity.md), section "Earlier `NodeId`s"). |
| pending handshake | An accepted connection attempt whose handshake the responder has not yet handed to the application ([01](01-quic-transport-and-identity.md)). |
| QUIC connection slot | One unit of the QUIC endpoint's live connection count. A dial claims one for each dial attempt when the dial starts. An accepted connection attempt claims one at QUIC-level admission. The slot is live until the connection closes, and closing from then until the connection drains ([01](01-quic-transport-and-identity.md), section "QUIC connection slots and pending handshakes"). |
| connection slot | One unit of the node's admitted-connection count: the `max_connections` ordinary connection slots plus the funded places. A dial claims one before it starts. An inbound connection claims one when its TLS handshake completes. The node releases it when it stops serving the connection ([02](02-handshake-sessions-and-regulation.md), section "Connection slots, the outbound reserve and the dial reserve"). |
| session slot | A service's local permission to hold one session with a peer. The opener reserves it after it has opened every stream of the session. The acceptor reserves it when the first stream of the session arrives. It lasts until the session's last stream task ends ([02](02-handshake-sessions-and-regulation.md), sections "Opening a session (opener)" and "Accepting a session (acceptor)"). |
| handshake slot | One of the `max_pending_handshakes` places that a connection holds while it runs the control handshake. An inbound connection reserves it at QUIC-level admission. An outbound connection takes it when its TLS handshake completes. Both release it when the control handshake ends ([02](02-handshake-sessions-and-regulation.md), section "Connection slots, the outbound reserve and the dial reserve"). |
| inbound share | The part of a limit `L` that inbound peers may take: `L` minus its outbound reserve ([02](02-handshake-sessions-and-regulation.md), section "Connection slots, the outbound reserve and the dial reserve"). |
| dial reserve | The QUIC connection slots that inbound connections and discovery dials cannot take, so that bootstrap and maintained dials can always start; 8 at defaults ([01](01-quic-transport-and-identity.md), section "QUIC connection slots and pending handshakes"; [02](02-handshake-sessions-and-regulation.md), section "Connection slots, the outbound reserve and the dial reserve"). |
| outbound reserve | The part of a limit `L` on ordinary connections or on concurrent control handshakes (`max_pending_handshakes`) that inbound peers cannot take: `max(1, floor(L / 4))` when `L >= 2`, and `0` otherwise ([02](02-handshake-sessions-and-regulation.md), section "Connection slots, the outbound reserve and the dial reserve"). |
| preferred place | A connection slot above the ordinary connection limit that only a node in the Miner Mesh preferred set may take ([08](08-overlay-miner-mesh.md)). |
| gateway | The node that a Miner Mesh gateway output names. Other mining nodes keep connections to it ([08](08-overlay-miner-mesh.md)). |
| preferred set | The Miner Mesh nodes that may take preferred places now, in rank order. A node in it is a preferred-set member ([08](08-overlay-miner-mesh.md), section "The hold and the preferred set"). |
| known node | A node that the local node has a registered connection to; an earlier `NodeId` that a Miner Mesh move maps to a registered peer; a node that discovery's candidate dialer ([03](03-reactor-discovery.md), section "Dialing") dials now; or a node that the book holds (entries and static candidates, expired or not) ([08](08-overlay-miner-mesh.md), section "Moves"). |
| funded places | The number of preferred places that the peer memory budget pays for, at most 10 ([02](02-handshake-sessions-and-regulation.md), section "Peer memory budget and connection count"). |
| legacy chain sync | The legacy stack's syncer, which downloads blocks from legacy TCP peers ([09](09-node-integration-and-dual-stack.md), section "Fallback to legacy chain sync"). |
| local send priority | A signed 32-bit number that orders the streams of one connection when they compete to send. Each node sets its own (§4.4). §4.3 assigns Zakura's values. [01](01-quic-transport-and-identity.md), section "Local send priority and the unsent low watermark", defines the scheduling rule. |
| node record | A node's signed statement of its key list, addresses, services, protocol range, network, chain, sequence and expiry, which discovery passes between nodes ([03](03-reactor-discovery.md)). |
| seed | A peer that the node's configuration lists for bootstrap ([03](03-reactor-discovery.md)). |
| self-record | The node record that the local node authors about itself ([03](03-reactor-discovery.md)). |
| book | The node-scoped store of node records that discovery has accepted, with local metadata per entry ([03](03-reactor-discovery.md), section "Book acceptance"). |
| static candidate | A seed as configuration gives it to the book: its `NodeId` and configured addresses, with no signature. When the book also holds a signed record of that `NodeId`, dial selection uses the record and skips the static candidate ([03](03-reactor-discovery.md)). |
| discovery round | One pass in which a node sends what discovery allows of `Hello`, `GetPeers` and `GetServices`, and handles the peer's `Hello` and the answers to its queries ([03](03-reactor-discovery.md), sections "Discovery round" and "Session state machine"). |
| dial cycle | One run of discovery's candidate dialer: the preferred pass, then the ordinary pass, at most once per second ([03](03-reactor-discovery.md), section "Dialing"). |
| sole owner, discovery-only connection | Discovery is the sole owner of a connection when no other service has an admitted session on it. Advertised service IDs do not count. A discovery-only connection is a connection whose sole owner is discovery ([03](03-reactor-discovery.md)). |
| stream | A QUIC bidirectional stream on a connection. |
| persistent stream, request/response stream | The two stream modes. A persistent stream carries its session's frames for the session's life and has no request ID. A request/response stream carries one request and its response and has a request ID ([02](02-handshake-sessions-and-regulation.md), section "Stream prelude"). |
| control stream | The first bidirectional stream of a connection. It carries the control handshake and no stream prelude ([02](02-handshake-sessions-and-regulation.md)). |
| control handshake | The exchange of the initiator's `Hello` and the responder's `Ack` on the control stream. It fixes the connection's capability mask and limits ([02](02-handshake-sessions-and-regulation.md), section "Control handshake"). |
| stream kind | A 16-bit number in a stream prelude that names the protocol a stream carries. Kind `0` names the control stream in the registry only; no prelude carries it. |
| stream prelude | The header at the start of every stream other than the control stream ([02](02-handshake-sessions-and-regulation.md)). |
| frame | One unit on a service stream: an 8-byte header followed by a payload ([02](02-handshake-sessions-and-regulation.md)). |
| message | The payload of a frame. A message type identifies it within one stream kind. |
| capability bit | One bit of the 64-bit capability mask that nodes negotiate in the control handshake. Each service owns one bit. |
| service | A protocol that runs on one or more stream kinds under one capability bit. The shipped services are discovery, header sync, block sync, transaction relay and BPv1. |
| reactor | The component of a node that implements one service and owns that service's node-scoped state. |
| session | One running instance of a service on one connection. It has one stream per stream kind of the service. It starts when all its streams are open and ends when any of them ends. |
| reopen | The start of a new session of the same service on the same connection after the previous session ended. |
| open mode | The rule that decides which side may open a service's streams: the initiator only, or either side. |
| opener, acceptor | The node that opens a session's streams, and the node that accepts them. Either may be the connection's initiator. |
| layout | The ordered list of stream kinds, one per stream, that one session of a service uses ([02](02-handshake-sessions-and-regulation.md), section "Sessions"). |
| frame cap | The largest frame, header included, that one end of a stream accepts. |
| header check | The checks a reader runs on a frame header before it reads the payload ([02](02-handshake-sessions-and-regulation.md), section "Header check"). |
| message table | The rows that a stream kind declares. Each row gives a message type, the payload length bounds and a role ([02](02-handshake-sessions-and-regulation.md), section "Message regulation"). Each reactor spec lists the tables of its stream kinds. |
| receive share, output share | The bytes that a peer may make the node hold on one stream kind of one connection, and the bytes that the node may queue for sending on that stream kind of that connection. A reactor spec states any output that it holds outside its output share. Each reactor spec gives the shares of its stream kinds. |
| peer memory budget | The node-wide ceiling on QUIC memory, from which the node derives how many connections it admits ([02](02-handshake-sessions-and-regulation.md), section "Peer memory budget and connection count"). |
| network code, chain ID | The `u32` that names a node's network (Mainnet, Testnet, Regtest or a configured network) and the 32-byte value that names its chain. Both nodes of a connection must agree on both ([02](02-handshake-sessions-and-regulation.md), section "Network codes, chain ID and private cohorts"). |
| peer routine | The task, or set of tasks, that runs one session. |
| node scope, connection scope, session scope | The lifetime of a piece of state. Session-scoped state ends with its session. Connection-scoped state survives a reopen and ends with its connection. Node-scoped state survives the connection. |
| fault close | A connection close in which the local node blames the peer for a protocol violation. It names one close row. |
| neutral close | A connection close that blames nobody. |
| close row | A named condition under which a node closes a connection as a fault close, for example `REG_CLOSE_5`. |
| reset code, close code | The QUIC application error code that a node puts in `RESET_STREAM` or `STOP_SENDING`, and in `CONNECTION_CLOSE` ([02](02-handshake-sessions-and-regulation.md), section "Close and reset codes"). |
| conformant peer | A peer that follows these specifications. A conformant peer never causes a fault close. |
| stall | A session that makes no progress within a set time. Each service defines its stall conditions. By default the first stall on a connection retires the session and parks the service, and a second stall closes the connection as a neutral close ([02](02-handshake-sessions-and-regulation.md), section "Stalls"). |
| retire (a session) | End a session without closing the connection. |
| park | Stop using a service with one peer for a set time without closing the connection. A service may key a park by connection or by peer. Refusing one inbound session is not a park: the acceptor ends the session, and the opener may offer it again after its reopen backoff ([02](02-handshake-sessions-and-regulation.md)). |
| readmitted session | The first session with a peer after the peer's park ended ([06](06-reactor-tx-relay.md)). |
| cooldown | A time during which the local node does not use a peer for one purpose, such as selection, redial or a service. Each spec that uses a cooldown says what it limits. |
| admission host | The key for per-address limits: the IPv4 address after the node folds IPv6 forms that embed one, the /64 prefix of a global unicast IPv6 address, or any other IPv6 address in full ([02](02-handshake-sessions-and-regulation.md), section "Admission host"). |
| per-host admission limit | The limit on registered connections and inbound handshakes in progress for each admission host ([02](02-handshake-sessions-and-regulation.md), section "Connection slots, the outbound reserve and the dial reserve"). |
| cadence | A token-bucket limit on how often a peer may send one unsolicited message type ([02](02-handshake-sessions-and-regulation.md)). |
| byte rate | A token-bucket limit on the payload bytes of one unsolicited message type ([02](02-handshake-sessions-and-regulation.md)). |
| receive credit | The flow-control limits (MAX_DATA, MAX_STREAM_DATA) that a receiver grants its peer. |
| credit hold | An application's request to keep bytes it has read counted against the connection's receive credit until it releases them ([01](01-quic-transport-and-identity.md)). |
| reservation | A requester's record of a request it sent. A response frame is valid only when it matches a live reservation ([02](02-handshake-sessions-and-regulation.md), section "Responses and reservations"). |
| commitment | A request responder's record of a request it accepted and must answer ([02](02-handshake-sessions-and-regulation.md), section "Requests and commitments"). |
| credit | Permission, granted by a subscriber, for the publisher to send a number of objects and bytes on a subscription ([02](02-handshake-sessions-and-regulation.md), section "Subscriptions"). |
| credit window | The credit granted so far on a subscription minus the progress acknowledged so far, in objects and in bytes ([02](02-handshake-sessions-and-regulation.md), section "Subscriptions"). |
| ending | The response that ends an exchange. Each exchange has exactly one ([02](02-handshake-sessions-and-regulation.md), section "Message regulation"). |
| publisher, subscriber | The node that sends pages on a subscription, and the node that opened the subscription ([02](02-handshake-sessions-and-regulation.md), section "Subscriptions"). |
| block body | The transactions of a block, which a node fetches after it has the block's header. Block sync carries a block body as the whole serialized block ([05](05-reactor-block-sync.md)). In [07](07-reactor-bpv1.md), "body" alone means BPv1's coded form: the transactions after the coinbase. |
| body claim | A node-scoped record that one service is fetching a block body, so that other services do not fetch it too ([09](09-node-integration-and-dual-stack.md)). |
| BPv1 window | The heights `(low, high]` in which BPv1 fetches bodies, which BPv1 publishes to the body claims with its metadata grace ([09](09-node-integration-and-dual-stack.md), section "BPv1 window and metadata grace"). |
| block-sync fallback | BPv1's hand-over of a block's body download to block sync ([07](07-reactor-bpv1.md), section "Repair and block-sync fallback"). |
| metadata grace | How long block sync and header sync wait for BPv1's metadata of a block in the BPv1 window: `min(1 s, 2 × median RTT + 250 ms)` ([07](07-reactor-bpv1.md), section "Window and metadata grace"). |
| BPv1 commitment | The hash `C` that binds a block's BPv1 coding, part root and proposer. The coinbase carries it in one BPv1 commitment output, and the BPv1 commitment check verifies it ([07](07-reactor-bpv1.md), section "BPv1 commitment"). It is not a commitment in the regulation sense. |
| pending metadata | BPv1 metadata that waits for admission because the header chain lacks the block's parent header ([07](07-reactor-bpv1.md), section "Metadata with a missing parent"). |
| grace hold | A short entry in the body claims that keeps block sync and header sync off a near-tip block for one metadata grace ([07](07-reactor-bpv1.md)), because a BPv1 peer is likely to deliver it ([09](09-node-integration-and-dual-stack.md)). |
| pool slot | The pool's permission to bring in one transaction that it has not yet decided on. Transaction relay holds one before it sends `GetTxs` ([09](09-node-integration-and-dual-stack.md), [06](06-reactor-tx-relay.md)). |
| verified tip | The highest block whose body the node has verified and committed to its chain state. |
| best header | The tip of the most-work chain of headers in the node's header chain. |
| best chain | The most-work chain of blocks that chain state has verified and committed. Its tip is the verified tip. |
| body anchor | The highest block in chain state that lies on the chain of headers from genesis to the best header ([09](09-node-integration-and-dual-stack.md), section "Block-sync driver"). |
| header chain | The node's durable store of validated block headers. It can hold several branches and marks one best header. Header sync and BPv1 add headers to it ([04](04-reactor-header-sync.md), [09](09-node-integration-and-dual-stack.md)). |
| sync coordinator | The node-scoped component that holds the apply phase, counts apply operations and publishes service demand ([09](09-node-integration-and-dual-stack.md)). |
| pool | The node's transaction pool. `mempool.implementation` selects the **core pool**, which serves transaction relay on the v2 stack, or the **classic pool**, which relays only through legacy peers ([09](09-node-integration-and-dual-stack.md), section "Mempool"). Unless a specification says otherwise, "pool" means the core pool: it verifies transactions, publishes snapshots and a numbered change log, and serves transaction relay ([06](06-reactor-tx-relay.md)). |
| txid | A transaction's 32-byte hash as the Zcash protocol specification defines it, in Zcash internal byte order. A block's Merkle root commits to the txids of its transactions. |
| unconditional peer | A peer whose IP address matches an entry of `network.unconditional_peers`: an address, an address in a range, or the address that a configured name resolves to. A pinned name gives an address only while a native connection proves its `NodeId`. The legacy stack keeps an unconditional peer connected and never bans it, and transaction relay charges it nothing ([09](09-node-integration-and-dual-stack.md), [06](06-reactor-tx-relay.md)). |
| exchange | One request or subscription and every response to it, up to and including its ending ([02](02-handshake-sessions-and-regulation.md), section "Message regulation"). Discovery calls its larger unit a discovery round ([03](03-reactor-discovery.md)). |
| local policy | Behavior that a node chooses for its own resources. It does not change what peers send or accept. |

## 3. Stack overview

### 3.1 Layers

A native connection is built in layers.
Each layer relies only on the layers below it.

| Layer | What it provides | Specification |
|---|---|---|
| QUIC transport and identity | UDP sockets, QUIC v1 connections, post-quantum TLS 1.3, `NodeId` authentication, congestion control, local send priorities | [01](01-quic-transport-and-identity.md) |
| Connection setup | Admission limits, the control handshake on the control stream, capability negotiation, duplicate-connection resolution | [02](02-handshake-sessions-and-regulation.md) |
| Sessions and frames | Stream preludes, sessions of one or two streams, frames, message regulation, stall handling, closes | [02](02-handshake-sessions-and-regulation.md) |
| Services | Discovery, header sync, block sync, transaction relay, BPv1 | [03](03-reactor-discovery.md), [04](04-reactor-header-sync.md), [05](05-reactor-block-sync.md), [06](06-reactor-tx-relay.md), [07](07-reactor-bpv1.md) |
| Overlay | Miner Mesh: preferred places for the gateways that recent blocks name, and for configured template nodes | [08](08-overlay-miner-mesh.md) |
| Node integration | Ownership of block application, cross-service body claims, the dual-stack upgrade and the fallback to legacy chain sync | [09](09-node-integration-and-dual-stack.md) |

[10](10-appendix-reserved-and-unmerged.md) lists unmerged and planned work.
It is not normative.

### 3.2 Connection structure

1. The initiator opens a QUIC connection with ALPN `p2p-v2/5`. TLS authenticates both `NodeId`s.
2. The initiator opens the control stream. The two nodes exchange the control handshake and agree on a capability mask and limits.
3. For each negotiated service, the side that the service's open mode selects opens the service's streams. Each stream starts with a stream prelude. The streams of one service form one session.
4. Each session carries frames. Each frame holds one message of that service.
5. A session can end and reopen without closing the connection. The connection ends when either node closes it, or when it is idle for the idle timeout.

### 3.3 Operating modes

The configuration key `network.p2p_stack` selects which P2P stacks a node runs.

| Value | Legacy TCP stack | v2 stack |
|---|---|---|
| `legacy` | Runs | Does not run |
| `zakura` | Does not run. Legacy interfaces receive a stub that holds no peers. | Runs |
| `dual` | Runs | Runs. Mutually capable legacy peers upgrade to v2 ([09](09-node-integration-and-dual-stack.md)). |
| `default` | Resolves to `legacy` on Mainnet and to `dual` on every other network. | |

The deprecated booleans `network.legacy_p2p` and `network.v2_p2p` still load:

- A configuration that sets `p2p_stack` and either deprecated boolean MUST fail to load.
- When neither deprecated boolean is set, the stack is the value of `p2p_stack`, or `default` when `p2p_stack` is also unset.
- Otherwise each unset boolean counts as `true`. (`true`, `true`) gives `dual`; (`true`, `false`) gives `legacy`; (`false`, `true`) gives `zakura`; (`false`, `false`) MUST fail to load.

A node on the v2 stack always runs discovery, header sync and block sync. It runs transaction relay and BPv1 unless configuration disables them, and transaction relay also needs the core pool. It offers capability bit 10 only after its header chain is ready. [09](09-node-integration-and-dual-stack.md), section "Services on the v2 stack", owns these conditions.

### 3.4 Node memory accounting (local policy)

[02](02-handshake-sessions-and-regulation.md), section "Peer memory budget and connection count", defines the QUIC peer memory budget and derives the ordinary and funded connection counts from it. Before binding, Zakura also validates its node-wide resource accounting (`NodeEnvelope`) against arithmetic overflow, invalid decoded-block allowances, and any QUIC charge above the peer memory budget, tracking decoded blocks and pipeline bytes separately. The logged retained-bytes total covers four terms:

- **QUIC**: fixed socket queues and pending handshake windows, plus `(ordinary + funded places)` times the per-connection QUIC share ([02](02-handshake-sessions-and-regulation.md)).
- **Transport**: the admitted connection limit times the sum of enabled stream receive and output shares.
- **TCP**: the legacy stack's configured ingress allowance (when legacy TCP runs).
- **Serving**: node output allowances for discovery, header sync and block sync, plus per-connection transaction-relay output held outside output shares ([06](06-reactor-tx-relay.md)) and per-session BPv1 output held outside output shares ([07](07-reactor-bpv1.md)).

Process memory also includes allocations outside these four terms, and the retained-bytes total is logged at startup rather than enforcing a second cap beyond the peer memory budget.

## 4. Registry

This section allocates protocol identifiers.
A new service, stream kind or ALPN MUST take its identifiers from this registry and MUST NOT reuse a retired identifier.

### 4.1 ALPN and protocol version

| Item | Value |
|---|---|
| ALPN | `p2p-v2/` followed by the protocol version in decimal, without leading zeros. Current: `p2p-v2/5`. |
| Protocol version | `5`. The minimum and the current native protocol version are both `5`. |
| Control handshake version | `1` |
| Legacy upgrade prelude version | `1` ([02](02-handshake-sessions-and-regulation.md)) |
| Channel bits | None allocated. A node supports no channel bit. |

Protocol versions `1` to `4` are retired.
Their QUIC profile, identity or key exchange differs from version `5`, so they do not interoperate with it.

### 4.2 Capability bits

Rules:

1. Each service MUST own exactly one capability bit.
2. A retired bit MUST NOT be assigned again, even after a protocol version change.
3. A reserved bit MUST NOT be assigned to any service other than the one it is reserved for.
4. A node MUST NOT offer a bit for a service it does not run.

| Bit | Status | Service | Stream kinds |
|---:|---|---|---|
| 0 | Retired | Legacy gossip over v2 | 2, 3 (retired) |
| 1 | Retired | Header sync that matched responses by order | — |
| 2 | Retired | Discovery stream version 1 | 4 (version 1) |
| 3 | Retired | Block sync stream version 2 | 6 (version 2) |
| 4 | Retired | Predecessor header-sync protocol | — |
| 5 | Retired | Header sync stream version 8 | 5 (version 8) |
| 6 | Reserved | Spentness hints (not shipped) | 8 (reserved) |
| 7 | Reserved | Wallet transaction submission (not shipped) | 7 (reserved) |
| 8 | Shipped | Block sync | 6 |
| 9 | Shipped | Discovery | 4 |
| 10 | Shipped | Header sync | 5 |
| 11 | Shipped | Transaction relay | 9, 10 |
| 12 | Retired | BPv1 stream version 1 | 11, 12 (version 1) |
| 13 | Shipped | BPv1 | 11, 12 |
| 14–29 | Free | — | — |
| 30 | Test only | Testkit recorder | 40, 41 |
| 31–47 | Free | — | — |
| 48 | Test only | Example reactor | 900–902 |
| 49, 50 | Test only | Testkit stream-conformance siblings | 950, 951 |
| 51–63 | Free | — | — |

Bit 14 is free, but an unmerged draft and a plan both claim it. The plan also claims stream kind 13 ([10](10-appendix-reserved-and-unmerged.md)).
Test code also declares bits 5, 6, 16, 17, 20, 52, 53 and 59 to 62, and kinds 42, 61, 62, 64 to 68, 70, 102, 903, 905 to 908, 910 to 915, 970 and 971.
The simulator registers kinds 900 to 903 under bits 59 to 62, and kind 900 at version 2.
A production node registers no test-only stream, so it resets a stream of any of these kinds as an unknown stream.
A new production allocation takes the lowest free bit from 14 and the lowest free kind from 13.

### 4.3 Stream kinds

The specification of each service defines the frame cap, queue depths, open mode, budgets and messages of its stream kinds.
This table allocates the numbers and sets the local send priority.

| Kind | Name | Version | Capability bit | Local send priority | Specification |
|---:|---|---:|---:|---:|---|
| 0 | control | 1 | none | 0 | [02](02-handshake-sessions-and-regulation.md) |
| 1 | unassigned | — | — | — | — |
| 2, 3 | retired | — | 0 | — | — |
| 4 | discovery | 2 | 9 | 0 | [03](03-reactor-discovery.md) |
| 5 | header sync | 9 | 10 | 10 | [04](04-reactor-header-sync.md) |
| 6 | block sync | 3 | 8 | 0 | [05](05-reactor-block-sync.md) |
| 7 | reserved: wallet transaction submission | — | 7 | — | [10](10-appendix-reserved-and-unmerged.md) |
| 8 | reserved: spentness hints | — | 6 | — | [10](10-appendix-reserved-and-unmerged.md) |
| 9 | transaction relay data | 1 | 11 | 0 | [06](06-reactor-tx-relay.md) |
| 10 | transaction relay state | 1 | 11 | 0 | [06](06-reactor-tx-relay.md) |
| 11 | BPv1 control | 2 | 13 | 30 | [07](07-reactor-bpv1.md) |
| 12 | BPv1 data | 2 | 13 | 20 | [07](07-reactor-bpv1.md) |
| 40, 41 | test only | 1 | 30 | 0 | — |
| 900–902 | test only | 1 | 48 | 0 | — |
| 950, 951 | test only | 1 | 49, 50 | 0 | — |
| 13–39, 42–899, 903–949, 952 and above | free | | | | |

No service declares kind `1`. Zakura's metrics label it `request`.
A node resets a stream of kind `1` as an unknown stream ([02](02-handshake-sessions-and-regulation.md)). A new allocation SHOULD skip kind `1`.
A node accepts each listed kind only at the version that this table gives. A stream prelude that names a listed kind at any other version is an unknown stream ([02](02-handshake-sessions-and-regulation.md), section "Inbound stream setup").

### 4.4 Local send priority

- A node MUST NOT send priorities on the wire. Each node applies its own.
- Zakura gives BPv1 control (`30`) precedence over BPv1 data (`20`), BPv1 data over header sync (`10`), and header sync over every other stream (`0`).

Reason: a block near the chain tip must reach peers before bulk block sync and transaction traffic on the same connection.

### 4.5 Discovery service IDs

A discovery service ID is a string of 1 to 32 ASCII bytes that a node puts in its node record to say which services it offers ([03](03-reactor-discovery.md)).
A new service ID MUST NOT equal a retired one.

| Service ID | Service | Advertised by default |
|---|---|---|
| `zakura.discovery.v1` | Discovery | Yes |
| `zakura.block_sync.v1` | Block sync | Yes |
| `zakura.header_sync.v2` | Header sync | Yes |
| `zakura.service_discovery.v1` | Service summaries in discovery | Yes |
| `tx-relay` | Transaction relay | When transaction relay runs |
| `bpv1` | BPv1 | When BPv1 runs |
| `zakura.header_sync.v1` | Retired header sync. Decoded for compatibility, never advertised. | No |

A node record lists at most 8 service IDs ([03](03-reactor-discovery.md)). The default node uses 6 of them.
A service may also seek its own ID: discovery then prefers candidates that list it. Transaction relay and BPv1 seek their own IDs.
A node lists `zakura.header_sync.v2` even while it withholds capability bit 10 (§3.3).

### 4.6 Legacy service bits

The legacy Zcash `version` message carries a 64-bit `services` field. Zakura uses these bits of it.

| Bit | Mask | Name | Rule |
|---:|---|---|---|
| 24 | `0x0000_0000_0100_0000` | `NODE_P2P_V2` | A node MUST set it when it runs the v2 stack (`zakura` or `dual`) and MUST NOT set it otherwise. After `version` and `verack`, a node that runs the v2 stack starts the `p2pv2up` upgrade ([02](02-handshake-sessions-and-regulation.md)) when the peer's `version` sets this bit. |
| 25 | `0x0000_0000_0200_0000` | `NODE_PRUNED` | Legacy protocol only. The v2 stack does not read it. |
| 26 | `0x0000_0000_0400_0000` | `NODE_BLOCK_PUSH` | Legacy protocol only. The v2 stack does not read it. |

Bits 24 to 31 are the range that the Bitcoin protocol leaves for temporary experiments.
A permanent assignment of any of these bits needs a new row here.

### 4.7 Shipped message index

Use the stream kind and message type together to select a message specification. All 26 shipped service messages appear below; control handshake and legacy upgrade messages live in [02](02-handshake-sessions-and-regulation.md).

| Stream kind | Type | Message | Specification |
|---:|---:|---|---|
| 4 | 1 | `Hello` | [03](03-reactor-discovery.md) |
| 4 | 2 | `GetPeers` | [03](03-reactor-discovery.md) |
| 4 | 3 | `Peers` | [03](03-reactor-discovery.md) |
| 4 | 4 | `GetServices` | [03](03-reactor-discovery.md) |
| 4 | 5 | `Services` | [03](03-reactor-discovery.md) |
| 5 | 1 | `Status` | [04](04-reactor-header-sync.md) |
| 5 | 2 | `SubscribeHeaders` | [04](04-reactor-header-sync.md) |
| 5 | 3 | `Headers` | [04](04-reactor-header-sync.md) |
| 5 | 4 | `HeadersOutcome` | [04](04-reactor-header-sync.md) |
| 6 | 1 | `Status` | [05](05-reactor-block-sync.md) |
| 6 | 2 | `GetBlocks` | [05](05-reactor-block-sync.md) |
| 6 | 3 | `Block` | [05](05-reactor-block-sync.md) |
| 6 | 4 | `BlocksDone` | [05](05-reactor-block-sync.md) |
| 6 | 5 | `RangeUnavailable` | [05](05-reactor-block-sync.md) |
| 9 | 2 | `Have` | [06](06-reactor-tx-relay.md) |
| 9 | 4 | `Tx` | [06](06-reactor-tx-relay.md) |
| 10 | 1 | `Hello` | [06](06-reactor-tx-relay.md) |
| 10 | 3 | `GetTxs` | [06](06-reactor-tx-relay.md) |
| 10 | 5 | `NotFound` | [06](06-reactor-tx-relay.md) |
| 11 | 4 | `Want` | [07](07-reactor-bpv1.md) |
| 11 | 5 | `StripeDone` | [07](07-reactor-bpv1.md) |
| 11 | 6 | `BlockDone` | [07](07-reactor-bpv1.md) |
| 12 | 1 | `HeaderMeta` | [07](07-reactor-bpv1.md) |
| 12 | 8 | `Part` | [07](07-reactor-bpv1.md) |
| 12 | 9 | `Have` | [07](07-reactor-bpv1.md) |
| 12 | 11 | `WantEnd` | [07](07-reactor-bpv1.md) |

## 5. State scope

Every service keeps state at one of three scopes (§2).
These rules apply to every service.

1. Session-scoped state MUST be released when its session ends. This includes request maps, buffers, queued frames, reservations, credits and credit holds.
2. State that limits a peer's rate or counts its stalls MUST be connection-scoped or node-scoped. A peer MUST NOT gain a fresh rate allowance, or a clean stall record, by ending a session and reopening it. Three shipped services depart from this rule: transaction relay and block sync keep the stall record of a readmitted session only in that session ([06](06-reactor-tx-relay.md) and [05](05-reactor-block-sync.md), Appendix B), and BPv1 keeps its pull pause, its first-stall record, the part and index counters of retired blocks, and the dropped-metadata allowance in session-scoped state ([07](07-reactor-bpv1.md), sections "Retired blocks and dropped metadata" and "Stalls", and Appendix B). A new service MUST NOT copy any of these departures.
3. When a session ends, the other sessions on the same connection MUST continue.
4. An operation that completes after its session ended, or after the state it was started for was replaced, MUST NOT change the newer state. It MUST still release the resources it holds.
5. A failure of the local node (a full local budget, a storage error, a panic in a service task) MUST NOT cause a fault close.

### 5.1 Implementation structure (local policy)

Zakura implements each service in two parts:

- A **state machine** holds the protocol state as plain values. Each transition takes the current time and one input and returns outputs. A state machine reads no clock and takes no lock, and it performs no I/O, no logging and no random-number generation.
- An **I/O shell** owns streams, tasks, locks, timers and storage clients. It feeds inputs to the state machine and carries out its outputs.

A lock that guards node-scoped state MUST NOT be held across an await point, payload decoding, cryptographic verification, storage access or socket I/O, unless a specification names the exception.
[03](03-reactor-discovery.md) names one: the discovery state lock covers self-record signing and the sequence-file write, so that no node publishes a lower sequence after a higher one.
Each bounded resource has one owner, and dropping the owner releases the resource.

Reason: the split lets tests drive every protocol decision with chosen inputs and times, and it keeps one slow peer from blocking others.

## 6. Interactions between services

Services do not send each other messages.
They interact through node-scoped state that the specifications in the Home column define.

| Interaction | Services | Summary | Home |
|---|---|---|---|
| Near-tip body ownership | BPv1, header sync, block sync | BPv1 claims a block body before it admits the block's header. Block sync does not fetch a claimed body. Block sync and header sync wait at most one metadata grace (a grace hold) before they fetch a near-tip body or header that a BPv1 peer is likely to deliver. | [09](09-node-integration-and-dual-stack.md) |
| Block-application ownership | Block sync, BPv1, legacy chain sync | One owner at a time applies blocks to chain state. During the fallback to legacy chain sync, block sync and BPv1 stop applying blocks. | [09](09-node-integration-and-dual-stack.md) |
| Capability renegotiation | All | When header demand first becomes enabled after startup, the node closes existing connections so that peers renegotiate with the header-sync bit. | [09](09-node-integration-and-dual-stack.md) (trigger), [02](02-handshake-sessions-and-regulation.md) (close) |
| Preferred places | Miner Mesh, discovery, admission | A ranking of the gateways that recent blocks name steers discovery dials and reserves connection places above the ordinary limit. | [08](08-overlay-miner-mesh.md) |
| Discovery-only connections | Discovery | When discovery is the only service on a connection, it closes the connection after its discovery round. | [03](03-reactor-discovery.md) |
| Header chain feed | Header sync, BPv1, block sync | Header sync and BPv1 add headers to the header chain. Block sync fetches the bodies that the header chain lacks. | [09](09-node-integration-and-dual-stack.md), [05](05-reactor-block-sync.md) |
| Service summaries | Discovery, header sync, block sync | Discovery publishes summaries of the local header-sync and block-sync state, and decides from the other services' sessions whether it is a connection's sole owner. | [03](03-reactor-discovery.md) |

## 7. Closes

[02](02-handshake-sessions-and-regulation.md) defines the close model: fault and neutral closes, the neutral causes, the QUIC close codes, and the five properties that every close row satisfies.
Each family of close rows belongs to one specification.

| Family | Rows | Specification |
|---|---:|---|
| `CONN_CLOSE_*` | 8 | [02](02-handshake-sessions-and-regulation.md) |
| `REG_CLOSE_*` | 19 | [02](02-handshake-sessions-and-regulation.md) |
| `DISCO_CLOSE_*` | 10 | [03](03-reactor-discovery.md) |
| `HSYNC_CLOSE_*` | 20 | [04](04-reactor-header-sync.md) |
| `BSYNC_CLOSE_*` | 16 | [05](05-reactor-block-sync.md) |
| `RELAY_CLOSE_*` | 8 | [06](06-reactor-tx-relay.md) |
| BPv1 rows | 16 | [07](07-reactor-bpv1.md) |

Row numbers in every family except `REG_CLOSE_*` have gaps.
A missing number names no fault close at this revision. An implementation MUST NOT give a missing number to a new fault condition.
A family may also define a row that a QUIC connection never reaches, because an earlier check closes the connection first.
The owning specification marks such rows.

## 8. Invariants

1. No two shipped services share a capability bit or a stream kind.
2. No shipped service uses a retired or reserved capability bit or stream kind.
3. A conformant peer never causes a fault close on any stream.
4. Ending one session never ends another session on the same connection, except through the stall escalation in [02](02-handshake-sessions-and-regulation.md).
5. In discovery and header sync, ending and reopening a session never resets a peer's rate limits or stall record. BPv1, transaction relay and block sync depart from this invariant (§5 rule 2).

## Appendix A. Source map

Paths are relative to the repository root at `f4df2a7e43`. `N` stands for `crates/zakura-network/src`.

| Section | Code |
|---|---|
| §3.3 Operating modes | `N/config.rs` (`P2pStack`, `P2pStack::resolve`, `p2p_stack_from_config`) |
| §3.3 Service enablement | `crates/zakurad/src/commands/start.rs` (`tx_relay_port`, `bpv1_handle`); `N/zakura/handler.rs` (`service_registry`, `set_header_sync_enabled`, `enable_header_sync_and_renegotiate`, `HeaderCapabilityEpochs`); `N/peer_set/no_legacy_peers.rs` (`NoLegacyPeers`) |
| §3.4 Node memory accounting | `N/zakura/node_envelope.rs` (`NodeEnvelope::for_node`), `N/zakura/transport/lifetime.rs` (`ResourceEnvelope::retained_frame_bytes`) |
| §4.1 ALPN | `N/zakura/handshake.rs` (`P2P_V2_ALPN`, `ZAKURA_PROTOCOL_VERSION_*`, `CONTROL_VERSION`) |
| §4.2 Capability bits | `N/zakura.rs` (comments on retired bits), `N/zakura/block_sync/wire.rs`, `N/zakura/tx_relay/wire.rs`, `N/zakura/bpv1/wire.rs`, `N/zakura/example_reactor.rs` |
| §4.2 Test bits | `N/zakura/testkit/recorder.rs` (`ZAKURA_CAP_TEST_RECORDER`), `N/zakura/testkit/stream_conformance/sibling.rs` (`SIBLINGS`), `crates/zakura-sim/src/harness/handshake_wire.rs` |
| §4.3 Stream kinds | `N/zakura/handler.rs` (`stream_kind_label`), each service's `wire.rs` or `service.rs` |
| §4.4 Priority | `N/zakura/transport/service.rs` (`Stream::priority`, `Stream::PERSISTENT`), `N/zakura/header_sync/v9/wire.rs`, `N/zakura/bpv1/wire.rs` |
| §4.5 Service IDs | `N/zakura/discovery/protocol.rs` (`SERVICE_ID_*`), `N/zakura/discovery/runtime.rs` (`default_advertised_services`), `N/zakura/tx_relay.rs`, `N/zakura/bpv1/service.rs` |
| §4.6 Legacy service bits | `N/protocol/external/types.rs` (`PeerServices`), `N/config.rs` (`Config::handshake_services`), `N/peer/handshake.rs` (`should_attempt_zakura_upgrade`) |
| §5.1 Structure | `N/zakura/example_reactor.rs` and `N/zakura/example_reactor/exchange.rs` (reference reactor) |
| §7 Close rows | `N/zakura/transport/close.rs` (`CloseRow`, `NeutralCause`), `N/zakura/bpv1/close.rs` (`Bpv1CloseRow`) |

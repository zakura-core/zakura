# 01 — QUIC transport and identity: design overview

Every v2 connection runs over QUIC v1 with a hybrid post-quantum TLS 1.3 handshake that authenticates both nodes by `NodeId`.
This layer converts UDP datagrams into authenticated bidirectional streams while bounding CPU and memory against unauthenticated or spoofed senders.
The control handshake, service sessions, and frame regulation live above it in [02](02-handshake-sessions-and-regulation.md).
Normative rules and test vectors are in [specs/01](../../specs/p2p/01-quic-transport-and-identity.md).

## Goals and constraints

- Authenticate peers with hybrid classical + post-quantum cryptography so neither a quantum adversary nor a break in a new primitive compromises sessions.
- Allow key addition and retirement without breaking `NodeId`s that other nodes already hold.
- Keep normal handshakes to 1 RTT despite multi-kilobyte post-quantum keys and signatures.
- Gate every inbound connection attempt before running post-quantum cryptography.
- Preserve fast near-tip bursts on connections that sit idle between blocks.

## How it works

A node derives its Ed25519 (tag `1`) and ML-DSA-65 (tag `3`) keys from one 32-byte node secret.
Its **key list** orders `(tag, value)` entries (raw Ed25519 key for tag `1`, 32-byte BLAKE2b key fingerprints for other tags), and its `NodeId` is the BLAKE2b-256 hash of that encoded list.
In TLS 1.3, each node sends a raw public key (`SubjectPublicKeyInfo`, RFC 7250) carrying its full **credential** (full signing keys plus any fingerprint-only retired keys), and authenticates with one private key exchange (`X25519MLKEM1024`, `0xfe24`) and one private composite signature scheme (`0xfe65`: Ed25519 + pure ML-DSA-65, both required).

```mermaid
sequenceDiagram
    participant I as Initiator
    participant R as Responder
    I->>R: Initial: ClientHello part 1 (1,200 B)
    Note over R: Admission hook before TLS: accept, refuse, retry, or ignore
    I->>R: Initial: ClientHello part 2 (1,200 B)
    I->>R: Initial: PING padding (1,200 B)
    R->>I: ServerHello, credential, composite signature (~7.9 KB)
    I->>R: Initiator credential, composite signature, Finished
    Note over I,R: Both NodeIds proven; 02 control handshake starts
```

## Main messages

| Message | QUIC packets | Direction | Purpose |
|---|---|---|---|
| `ClientHello` | Initial (2 packets) | Initiator → responder | Offers ALPN `p2p-v2/5`, `X25519MLKEM1024` share, and `0xfe65` |
| Hello padding | Initial (1 packet) | Initiator → responder | Raises responder anti-amplification budget to 10,800 B for 1-RTT completion |
| `Retry` | Retry | Responder → initiator | Stateless source-address proof under handshake pressure |
| `ServerHello` .. `Finished` | Initial (`ServerHello`), then Handshake | Both | Mutual credential exchange, `NodeId` verification, and composite signatures |

## Notable design choices

### Owned QUIC driver without shared locks

Zakura drives `quinn-proto` directly with one task per UDP socket and one task per connection, so no mutex guards QUIC state.
Owning the driver enables pre-TLS admission hooks, serving local commands ahead of peer datagrams, holding one transmit datagram across transient socket backpressure, and credit holds that keep read bytes counted against QUIC flow control until the consumer releases them.

### Forward-compatible `NodeId` prefix proofs

Adding a key appends a higher tag so every earlier key list is a prefix of the new list.
During TLS, a credential proves its full `NodeId` plus the `NodeId` of every prefix (re-encoded with its prefix length) that still contains both signing tags (up to 31 IDs total).
The dialer ignores any earlier list that omits a signing key used in this handshake, preventing a new key alone from claiming an earlier identity.
Retired non-Ed25519 keys can shrink to 32-byte fingerprints without changing any `NodeId`.

### Hybrid cryptography sized to the threat lifetime

Key exchange uses ML-KEM-1024 + X25519 because recorded ciphertext faces future decryption ("harvest now, decrypt later").
Handshake authentication only needs live unforgeability, so ML-DSA-65 + Ed25519 saves bandwidth over ML-DSA-87 while preserving hybrid security.

### Padded 1-RTT post-quantum handshake

QUIC caps responder bytes to `3×` received bytes before address validation.
A two-datagram ClientHello (`2,400 B`) permits only `7,200 B`, short of the responder's ~`7.9 KB` first flight.
Sending one extra `1,200 B` padded Initial datagram lifts the allowance to `10,800 B` so standard handshakes finish in 1 RTT.
A responder near the `10,385 B` credential cap emits ~`14 KB` (staying inside the `16 KiB` CRYPTO buffer) and takes 2 RTTs.

### Admission before cryptography

ML-KEM and ML-DSA cost far more CPU than sending a UDP datagram.
Before any TLS work, the admission hook inspects remote address, validation status, and pending handshake counts.
Under load, unvalidated callers receive stateless `Retry` packets, preventing spoofed-source floods from filling handshake slots.

### Burst-friendly CUBIC and local send priority

Standard CUBIC advances its growth curve during idle periods, causing oversized bursts after silence.
Zakura shifts CUBIC's epoch forward across idle gaps while starting connections at a `512 KiB` initial window so newly mined blocks leave immediately without slow start.
Streams carry local send priorities so urgent traffic preempts queued bulk streams, though a large transfer can still occupy capacity already assigned.

## Limits and failure handling

- Datagram queues cap at `16 MiB` per live connection, `64 KiB` per closing connection, and `256 MiB` per socket; excess datagrams drop.
- Node-wide QUIC slots bound live, inbound, and closing connections; inbound attempts cannot take the dial reserve (`8` slots at defaults).
- Handshakes time out after `10 s` (clearing pending status within `3 s` more). Closing connections immediately drop stream buffers and skip draining when closing slots are full.
- Identity, signature, or ALPN failures send TLS alerts and classify dial errors so callers back off appropriately.

## Related documents

- [specs/01](../../specs/p2p/01-quic-transport-and-identity.md): wire encodings, cryptographic parameters, alerts, and test vectors.
- [00 Architecture and registry](00-architecture-and-registry.md): ALPN and local send priorities.
- [02 Handshake, sessions and regulation](02-handshake-sessions-and-regulation.md): control handshake, admission policy, and connection limits.
- [03 Discovery](03-reactor-discovery.md): dual-signed node records using the same node keys.

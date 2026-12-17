# 01 — QUIC transport and identity specification

Status: normative. Describes `origin/main` at `f4df2a7e43` (`v1.10.1`).
Design overview: [design/01](../../design/p2p/01-quic-transport-and-identity.md).

## 1. Scope

This document specifies the transport under every native connection:

- the QUIC profile: version, ALPN, transport parameters and stream behavior (§3);
- node identity: the key list, the `NodeId`, the credential, earlier-ID proofs and the key file (§4);
- the TLS 1.3 profile: hybrid key exchange, composite signature and raw public keys (§5);
- connection establishment: QUIC-level admission, Retry, the hello padding datagram and dialing (§6);
- the transport's local policy: congestion control, receive credit, local send priority, queue bounds, QUIC connection slots and closing connections (§7);
- the closes and dial errors that the transport produces (§8).

The transport relies on these standards:

- QUIC: RFC 9000, RFC 9001 and RFC 9002;
- TLS 1.3 (RFC 8446), ALPN (RFC 7301) and raw public keys (RFC 7250);
- Ed25519 (RFC 8032), X25519 (RFC 7748), BLAKE2b (RFC 7693, with the personalization of §4.3), ML-KEM (FIPS 203) and ML-DSA (FIPS 204);
- CUBIC (RFC 9438).

The registry in [00](00-architecture-and-registry.md) allocates the ALPN, the protocol version and the local send priorities.

[02](02-handshake-sessions-and-regulation.md) specifies what runs above a connection: the control handshake, the stream prelude, frames, the admission host, handshake cadence, Zakura's admission policy, connection limits and the peer memory budget.
This document specifies the admission hook through which 02's policy runs (§6.2) and the limits that the transport enforces itself.

A node has no NAT traversal, hole punching or relay.
It dials only the direct UDP addresses it knows.

## 2. Terms

Stack-wide terms are in the glossary of [00](00-architecture-and-registry.md), among them node, peer, `NodeId`, connection, initiator, responder, stream, local policy, key list, key fingerprint, earlier `NodeId`, QUIC connection slot, handshake slot, inbound share, local send priority, dial, dial attempt, pending handshake, credit hold, node secret, key tag, signing tags, connection attempt, QUIC-level admission, admission hook, closing connection and receive credit.

| Term | Definition |
|---|---|
| credential | The list of public keys and key fingerprints that a node presents in TLS (§4.5). Each credential determines one key list. |
| full key | A credential entry that carries a whole public key. |
| fingerprint-only entry | A credential entry that carries only a key fingerprint. |
| composite signature | An Ed25519 signature followed by an ML-DSA-65 signature over the same message (§5.3). |
| dialed `NodeId` | The `NodeId` that an initiator requires the responder to prove. |
| address validation | Proof that a remote address receives the packets sent to it (RFC 9000 §8.1). |
| amplification allowance | The bytes a responder may send to an unvalidated address: three times the bytes it received from that address (RFC 9000 §8.1). |
| hello padding datagram | The extra Initial datagram that an initiator sends so that the responder's first flight fits the amplification allowance (§6.4). |
| pending group | The key under which the transport counts pending handshakes per remote address. The admission hook chooses it. Zakura uses the admission host. |
| admitted address | A connection's remote address at its start, mapped as in §6.1: for a responder, the source of the first Initial datagram; for an initiator, the address of the winning dial attempt (§6.6). It never changes (§6.7). |

## 3. QUIC profile

### 3.1 Version

1. An initiator MUST send QUIC version 1 (`0x00000001`).
2. A responder MUST accept version 1.
3. A responder answers an unsupported version with a Version Negotiation packet (RFC 9000 §6).

Appendix B notes that the Zakura responder also accepts six draft versions.

### 3.2 ALPN

1. Every connection MUST negotiate an ALPN (RFC 9001 §8.1).
2. The initiator offers the ALPNs it supports, newest first. The 00 registry lists the current ALPN. Zakura offers only that ALPN.
3. The responder selects the first ALPN in its own list that the initiator offered.
4. If the initiator offered no ALPN in the responder's list, the responder MUST abort the handshake with alert `no_application_protocol` (120).
5. A dial with an empty ALPN list fails before the initiator sends a packet (§6.6).

Reason: the ALPN names the whole profile in §3 to §5, so a node with a different profile fails at the first round trip.

### 3.3 Transport parameters

Each node sends the transport parameters below (RFC 9000 §18.2).
A parameter that the table marks absent is not sent.

| Parameter | ID | Value | Rule |
|---|---|---|---|
| `original_destination_connection_id`, `initial_source_connection_id`, `retry_source_connection_id`, `stateless_reset_token` | `0x00`, `0x0f`, `0x10`, `0x02` | As RFC 9000 §7.3 and §10.3 require | |
| `max_idle_timeout` | `0x01` | `idle_timeout_secs` × 1,000 ms; 150,000 ms by default | Each node uses the smaller of the two nodes' values (RFC 9000 §10.1). |
| `max_udp_payload_size` | `0x03` | 1,472 | The receiver drops longer UDP payloads (§7.4). |
| `initial_max_data` | `0x04` | The connection receive window (§7.2) | |
| `initial_max_stream_data_bidi_local`, `_bidi_remote`, `_uni` | `0x05`, `0x06`, `0x07` | The stream receive window (§7.2) | |
| `initial_max_streams_bidi` | `0x08` | `max_bidi_streams` (§9.3) | |
| `initial_max_streams_uni` | `0x09` | `0` (default, not sent) | A peer MUST NOT open a unidirectional stream. The receiver closes the connection with `STREAM_LIMIT_ERROR` (RFC 9000 §4.6). |
| `ack_delay_exponent` | `0x0a` | 3 (default, not sent) | |
| `max_ack_delay` | `0x0b` | 25 ms (default, not sent) | |
| `disable_active_migration` | `0x0c` | Absent | A responder allows the initiator to migrate (§6.7). |
| `preferred_address` | `0x0d` | Absent | |
| `active_connection_id_limit` | `0x0e` | 5 | |
| `max_datagram_frame_size` (RFC 9221) | `0x20` | Absent | A peer MUST NOT send DATAGRAM frames. |
| `grease_quic_bit` (RFC 9287) | `0x2ab2` | Absent | A peer MUST set the QUIC fixed bit in every packet. |
| `min_ack_delay` (draft-ietf-quic-ack-frequency-07) | `0xff04de1b` | 1,000 µs | Always sent. A node sends ACK_FREQUENCY frames only when `ack_frequency` is `true` and the peer sent `min_ack_delay`. |
| One reserved parameter | 31 × N + 27 | Random | Greasing (RFC 9000 §18.1). The receiver ignores it. |

A node writes the parameters in a random order.

### 3.4 Other QUIC behavior

1. A responder MUST NOT send NEW_TOKEN frames. Only Retry tokens validate an address at admission (§6.3).
2. An initiator pads every datagram that carries an Initial packet to at least 1,200 B (RFC 9000 §14.1). A responder drops Initial datagrams shorter than 1,200 B.
3. A node neither sets nor reads ECN codepoints.
4. A node may flip the latency spin bit (RFC 9000 §17.4).
5. A node MUST accept a CRYPTO frame whose data ends at most 16,384 B past the CRYPTO data that the node has passed to TLS in the same packet number space. A CRYPTO frame that ends further out closes the connection with `CRYPTO_BUFFER_EXCEEDED` (`0x0d`). The credential size cap (§4.5) keeps each node's Handshake-space flight within this bound, so reordering between two conformant nodes never triggers the close. A node that keeps only the RFC 9000 minimum of 4,096 B would close Zakura peers when packets arrive out of order.
6. After the handshake completes, a node sends a PING when it has received no packet from the peer for `keep_alive_interval_secs` (10 s by default). Each packet that the node receives and authenticates restarts this timer. Packets that the node sends do not restart it.

### 3.5 Streams

1. A connection carries only bidirectional streams.
2. A node MAY raise its stream limit after the handshake with MAX_STREAMS. 02 sets Zakura's stream limit.
3. When the application drops a send half without finishing it, the node finishes the stream: the peer receives a FIN, not a reset.
4. When the application drops a receive half before the end of the stream, the node sends STOP_SENDING with code `0`.
5. When a node receives STOP_SENDING with code `C`, it fails pending writes on that stream and sends RESET_STREAM with code `C` (RFC 9000 §3.5).
   If the peer opened the stream and the application has not accepted it yet, the node sends the RESET_STREAM when the application accepts the stream.

### 3.6 Profile changes

A change to any wire rule in §3, §4 or §5 breaks interoperability.
Such a change MUST come with a new ALPN from the 00 registry.

## 4. Node identity

### 4.1 Keys

1. A node derives every key from its node secret.
2. The node's Ed25519 public key is the RFC 8032 public key of the node secret: a 32-byte compressed Edwards point.
3. The node's ML-DSA-65 key pair is `ML-DSA.KeyGen_internal(ξ)` (FIPS 204, Algorithm 6).
   `ξ` is the 32-byte keyed BLAKE2b hash (§4.3) with key = node secret, personalization = `Zakura_MLDSA65v1` (16 ASCII bytes), salt = zero and an empty message.
4. The ML-DSA-65 public key is 1,952 B.

A **valid Ed25519 key** is 32 bytes that pass every check below:

1. The bytes decode to a curve point (RFC 8032 §5.1.3).
2. The point re-encodes to the same 32 bytes.
3. The point does not have small order (an order that divides 8).

A valid Ed25519 key may have a torsion component.
Strict Ed25519 verification rejects such a key.

**Strict Ed25519 verification** of a 64-byte signature `R ‖ S` by key `A` over message `M` passes only if every check below passes:

1. `A` and `R` each decode to a curve point, re-encode to the same 32 bytes, do not have small order, and have no torsion component (each lies in the prime-order subgroup).
2. `S`, read as a little-endian integer, is less than the group order `L`.
3. `[S]B = R + [k]A`, with `k = SHA-512(R ‖ A ‖ M) mod L` (the cofactorless equation of RFC 8032 §5.1.7, without the factor 8).

This is pure Ed25519 (RFC 8032), not Ed25519ph or Ed25519ctx.
The TLS handshake (§5.3) and discovery records ([03](03-reactor-discovery.md)) use it.

### 4.2 Key list

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `count` | `u8` | `1..=32` |
| 1 | 34 × `count` | `entries` | entry[`count`] | Tags increase from entry to entry |

Each entry:

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 2 | `tag` | `u16le` | Nonzero, and greater than the previous entry's tag |
| 2 | 32 | `value` | `[u8; 32]` | Tag `1`: the Ed25519 public key. Any other tag: a key fingerprint (§4.3). |

A key list is 35 to 1,089 B.

| Tag | Key | Value |
|---:|---|---|
| `1` | Ed25519 public key | The key itself. It MUST be a valid Ed25519 key. |
| `2` | Retired (ML-DSA-44 of an earlier protocol version) | Read as an unknown tag |
| `3` | ML-DSA-65 public key | `fingerprint(3, key)` |
| Other | Unassigned | Read as an unknown tag |

The key list of a node built from §4.1 is `[(1, Ed25519 public key), (3, fingerprint(3, ML-DSA-65 public key))]`, 69 B long.

Receiver rules (in check order; each failure rejects the list):

1. The input is empty.
2. `count` is `0` or greater than `32`.
3. The length is not `1 + 34 × count`.
4. For each entry in order: the tag is not greater than the previous tag (the first tag is compared with `0`, so tag `0` fails), or the tag is `1` and the value is not a valid Ed25519 key (§4.1): it does not decode to a point, its encoding is not canonical, or the point has small order.

Rule 4 makes such a key a decoding failure of the list. No signature check is needed to reject it.

A receiver MUST keep unknown tags byte for byte. They enter the `NodeId` hash.

A node that adds a key MUST give the key a tag greater than every tag in its list and append the entry.
Every earlier key list of the node is then a prefix of the current one, and the node can still prove its earlier `NodeId`s (§4.7).

### 4.3 Key fingerprint

BLAKE2b in this document uses the full parameter block of the BLAKE2 specification (Aumasson, Neves, Wilcox-O'Hearn and Winnerlein, "BLAKE2: simpler, smaller, fast as MD5", 2013): digest length 32, key length as given, salt zero, and the 16-byte personalization in parameter-block bytes 48 to 63. RFC 7693 covers only an all-zero personalization.

`fingerprint(tag, key) = BLAKE2b-256(personalization = "Zakura_KeyFpr_v1", message = u16le(tag) || key)`, unkeyed, 32-byte output.

A key list carries the tag-`1` Ed25519 key itself, not its fingerprint.
Every other key list value is this fingerprint: the value for the node's ML-DSA-65 key, the value a credential carries in a fingerprint-only entry, and the ML-DSA-65 key fingerprint in a discovery record ([03](03-reactor-discovery.md)).

### 4.4 `NodeId`

`NodeId = BLAKE2b-256(personalization = "Zakura_NodeId_v1", message = encoded key list)`, unkeyed, 32-byte output.

Any 32 bytes form a well-formed `NodeId`.

Text form, shared by `NodeId`, Ed25519 public keys and node secrets:

1. A writer MUST write 64 lowercase hexadecimal characters.
2. A reader MUST accept 64 hexadecimal characters in either case.
3. A reader MUST accept 52 RFC 4648 base32 characters: alphabet `A`–`Z` and `2`–`7` in either case, no padding, and the 4 low bits of the last character zero.

### 4.5 Credential

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 1 | `count` | `u8` | `1..=32` |
| 1 | var | `entries` | entry[`count`] | Tags increase from entry to entry |

Each entry:

| Offset | Size | Field | Type | Rule |
|---:|---:|---|---|---|
| 0 | 2 | `tag` | `u16le` | Nonzero, and greater than the previous entry's tag |
| 2 | 2 | `length` | `u16le` | Bit 15 set: fingerprint-only entry. Bits 0 to 14: the size of `bytes`. |
| 4 | var | `bytes` | `[u8; length & 0x7fff]` | A full key or a key fingerprint |

Sender rules:

1. A full key under tag `1` is 32 B and is a valid Ed25519 key.
2. A full key under tag `3` is 1,952 B.
3. A full key under any other tag is 1 to 2,592 B.
4. A fingerprint-only entry has length bits equal to `32`, carries `fingerprint(tag, key)`, and does not use tag `1`.
5. The whole credential is at most 10,385 B.

Reason: 10,385 B keeps a responder's whole first flight within the 16,384-byte CRYPTO buffer (§3.4).

A node's credential carries its Ed25519 key under tag `1` and its ML-DSA-65 public key under tag `3`, both as full keys: 1,993 B.

A node that retires a key, other than its Ed25519 key, can keep the key's entry as a fingerprint-only entry.
The key list, and so every `NodeId`, stays the same, because a full key and its fingerprint-only entry give the same key list value.
A retired key cannot sign: a fingerprint-only entry under a signing tag proves nothing (§4.7).

The **key list of a credential** has the credential's tags in the same order. Each value is:

- for a tag-`1` full key: the key;
- for another full key: `fingerprint(tag, key)`;
- for a fingerprint-only entry: the 32 carried bytes.

Receiver rules (in check order; each failure rejects the credential):

1. The input is longer than 10,385 B.
2. The input is empty.
3. `count` is `0` or greater than `32`.
4. For each entry in order: the header is truncated; the fingerprint-only bit is set and the length bits are not `32`; the length is greater than 2,592; or the bytes are truncated.
5. Bytes remain after the last entry.
6. For each entry: a full key has the wrong length for its tag (rules 1 to 3 above), or a fingerprint-only entry uses tag `1`.
7. The credential's key list breaks a key list rule (§4.2, rule 4).

### 4.6 Certificate encoding

A node carries its credential in TLS as a raw public key (RFC 7250): this DER `SubjectPublicKeyInfo`.

```text
SEQUENCE {
  SEQUENCE {                      -- AlgorithmIdentifier, no parameters
    OBJECT IDENTIFIER 2.25.141156145174207769675414719167485054362
  }
  BIT STRING { 0 unused bits, credential }
}
```

The OID is the UUID OID (ITU-T X.667) of UUID `6a31af47-5aa9-48c7-8ab9-d117edca0d9a`.
The `AlgorithmIdentifier` encodes as these 24 bytes:

```text
30 16 06 14 69 81 d4 b1 d7 d1 eb aa ca a3 8f 8a dc f4 a2 fe ee a8 9b 1a
```

A 1,993-byte credential gives a 2,026-byte certificate that begins `30 82 07 e6`, then the `AlgorithmIdentifier`, then `03 82 07 ca 00`.

Receiver rules (in check order; each failure rejects the certificate, and every failure draws the same alert):

1. The input is not one DER SEQUENCE with nothing after it. Zakura reads lengths in short form or as `0x81` or `0x82` long form, which covers the largest credential.
2. The first element of the SEQUENCE is not the 24-byte `AlgorithmIdentifier` above: the OID differs, or parameters are present.
3. The second element is not a BIT STRING, or bytes follow it inside the SEQUENCE.
4. The BIT STRING has nonzero unused bits.
5. The BIT STRING contents fail §4.5.
6. The input is not the canonical DER encoding of the decoded credential, for example because a length uses a longer form than it needs.

§5.4 gives the TLS alert for each failure.

### 4.7 Earlier `NodeId`s

Let a credential's key list have `n` entries.
Let `s` be the length of the shortest prefix that holds both signing tags.

A credential **proves** a set of `NodeId`s:

1. If the credential lacks a full key for tag `1` or tag `3`, it proves nothing.
2. Otherwise it proves the `NodeId` of the whole key list.
3. It also proves the `NodeId` of each prefix of length `k`, for `s ≤ k < n`. These are the earlier `NodeId`s. To hash a prefix of length `k`, the verifier MUST re-encode the prefix as a valid key list with count byte `u8(k)` followed by the first `k` entries (`u8(k) || entry[0] || ... || entry[k-1]`), rather than slicing the encoded full list with its original count byte `n`. For example, a key list with tags `[1, 3, 9]` proves the `NodeId` of `u8(3) || entry(1) || entry(3) || entry(9)` and the earlier `NodeId` of `u8(2) || entry(1) || entry(3)`.

A credential proves at most 31 `NodeId`s: `n ≤ 32` and `s ≥ 2`, so at most 30 are earlier `NodeId`s.

Rules:

1. An initiator MUST accept the responder's credential only if the credential proves the dialed `NodeId` (§5.4).
2. A responder does not check the initiator's `NodeId`. It learns the `NodeId` and the earlier `NodeId`s from the credential.
3. A node MUST NOT dial a `NodeId` that its own credential proves (§6.6).

Reason: a peer that adds a key keeps every `NodeId` that other nodes already know, as long as the prefix still holds both signing keys.

### 4.8 Record signatures

[03](03-reactor-discovery.md) signs node records and defines the signed message.
This section defines the ML-DSA-65 half.

1. The signer uses `ML-DSA.Sign` (FIPS 204, Algorithm 2; pure ML-DSA, not HashML-DSA) with context string `Zakura node record ML-DSA-65 v1` (31 B) and 32 fresh random bytes.
2. The verifier checks that the ML-DSA-65 public key is 1,952 B.
3. The verifier checks that `fingerprint(3, key)` equals the tag-`3` value of the signer's key list.
4. The verifier runs `ML-DSA.Verify` under the same context string.

Reason: the TLS handshake uses a different context string (§5.3), so a record signature never verifies as a handshake signature, and the reverse.

### 4.9 Test vectors

| Input | Output |
|---|---|
| Key list: one entry, tag `1`, value = RFC 8032 §7.1 test 1 public key `d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a` (35 B) | `NodeId` `b596e1f72ff13a26526121761aaa59cdc0b0414ec5673ffcf40e45613c624ce5` |
| Key list: the entry above, then tag `0x0102` with value 32 × `0xab` (69 B) | `NodeId` `a849105942d50fa486dfb52ce19533507e265f703349e9f24d413247a20bef99` |
| `fingerprint(2, ab ab ab ab)` | `7ace21a146bcda05d7b4257192a0f3bcf0eec65249ea953d3aa629ea9cd7685e` |
| `ξ` for node secret 32 × `0x07` | `bff8a2ef4140474cd7814ae25071788c5a2edb3e1dbc0c1769a8a38c19b3c77c` |
| `NodeId` for node secret 32 × `0x01` | `bee4ed7d2e07dd73d681bdc52e8efb8aa4860cfbe832ef5b1479d7b313a9b72f` |

### 4.10 Key file (local policy)

A node finds its node secret in this order:

1. If `[network] zakura_node_secret_key` is set, the node uses it. A value that does not parse as a node secret (§4.4 text form) stops startup.
2. Otherwise the node reads `<identity_dir>/<network>.zakura-iroh-secret-key`. `<network>` is the lowercase network name. `[network] identity_dir` defaults to `~/.zakura`, or to `.zakura` in the current directory when the user has no home directory.
3. The node trims surrounding whitespace and parses the content in the §4.4 text form. Zakura writes 64 lowercase hexadecimal characters.
4. If the file is missing, the node draws a random node secret and writes it to a temporary file in the same directory with owner-only permissions (`0600`). The node hard-links the temporary file to the key file name, then syncs the directory. If another process created the key file first, the node uses that file's node secret. If the file system refuses the hard link as unsupported or not permitted, an ordinary node renames the temporary file instead, and a Miner Mesh gateway stops startup.
5. If the file is unreadable or does not parse, the node logs a warning, draws a new node secret and replaces the file atomically. It then restricts the file to `0600`; a failure to restrict it only logs a warning. The node's `NodeId` changes.
6. If the node cannot write the file, it uses the new node secret for this run only.
7. A Miner Mesh gateway ([08](08-overlay-miner-mesh.md)) stops startup instead of taking steps 5 and 6.

## 5. TLS profile

### 5.1 Handshake

1. Nodes use TLS 1.3 (RFC 8446) inside QUIC (RFC 9001) and no other TLS version.
2. Both nodes authenticate with raw public keys (RFC 7250).
   The initiator sends `client_certificate_type` and `server_certificate_type` extensions that list only `RawPublicKey` (`2`).
   The responder MUST send a CertificateRequest.
3. Each Certificate message carries one entry: the sender's certificate (§4.6). An initiator whose CertificateRequest does not list `0xfe65` sends a Certificate message with no entry.
4. The initiator MUST NOT send `server_name`.
5. Neither node uses resumption or early data. The initiator sends no `pre_shared_key` and no `early_data`. The responder sends no NewSessionTicket.
6. `supported_groups` and `key_share` list only `X25519MLKEM1024` (`0xfe24`, §5.2).
7. `signature_algorithms` in the ClientHello and in the CertificateRequest list only `0xfe65` (§5.3).
8. Zakura offers the cipher suites `TLS_AES_256_GCM_SHA384`, `TLS_AES_128_GCM_SHA256` and `TLS_CHACHA20_POLY1305_SHA256`, in that order. The responder follows the initiator's order, so two Zakura nodes use `TLS_AES_256_GCM_SHA384`. QUIC Initial packets use AES-128-GCM in every case (RFC 9001 §5).

If the initiator lists `0xfe24` in `supported_groups` without a key share for it, the responder sends a HelloRetryRequest for `0xfe24`.

### 5.2 Key exchange: `X25519MLKEM1024`

Code point: `0xfe24` (private use).

| Share | Contents | Size |
|---|---|---:|
| Initiator `key_share` | ML-KEM-1024 encapsulation key (1,568 B) ‖ X25519 public key (32 B) | 1,600 B |
| Responder `key_share` | ML-KEM-1024 ciphertext (1,568 B) ‖ X25519 public key (32 B) | 1,600 B |
| Shared secret | ML-KEM-1024 shared secret (32 B) ‖ X25519 shared secret (32 B) | 64 B |

The shared secret is the TLS 1.3 (EC)DHE input (RFC 8446 §7.1).

Responder rules (in check order):

1. The initiator's share is not 1,600 B → alert `illegal_parameter` (47).
2. The encapsulation key fails the FIPS 203 §7.2 modulus check → alert `illegal_parameter` (47). The responder runs this check before it draws randomness.
3. The X25519 result is all zero (RFC 7748 §6.1) → alert `illegal_parameter` (47).

Initiator rules:

1. The responder's share is not 1,600 B, or the X25519 result is all zero → alert `illegal_parameter` (47).
2. ML-KEM decapsulation uses implicit rejection (FIPS 203). A bad ciphertext gives a wrong shared secret. The initiator then cannot decrypt the responder's Handshake packets, and the dial attempt ends at its deadline.

### 5.3 Composite signature: `0xfe65`

Code point: `0xfe65` (private use).

The signed message `m` is the CertificateVerify content of RFC 8446 §4.4.3: 64 bytes of `0x20`, the context string for the sender's role, one `0x00` byte, and the transcript hash.

| Part | Algorithm | Size |
|---|---|---:|
| Ed25519 signature | Ed25519 of RFC 8032 (not Ed25519ph or Ed25519ctx) over `m`, with the tag-`1` key | 64 B |
| ML-DSA-65 signature | `ML-DSA.Sign` (FIPS 204, Algorithm 2; pure ML-DSA) over `m` with context string `Zakura TLS 1.3 Ed25519+ML-DSA-65 v1` (35 B) and 32 fresh random bytes, with the tag-`3` key | 3,309 B |
| Composite signature | Ed25519 signature ‖ ML-DSA-65 signature | 3,373 B |

Verifier rules (in check order):

1. The CertificateVerify names a scheme other than `0xfe65` → alert `illegal_parameter` (47).
2. The signature is not 3,373 B → alert `decrypt_error` (51).
3. The Ed25519 half fails strict Ed25519 verification (§4.1) over `m` with the tag-`1` key → alert `decrypt_error` (51).
4. The ML-DSA-65 half fails `ML-DSA.Verify` under the context string, with the tag-`3` full key → alert `decrypt_error` (51).

### 5.4 Credential verification

Each node verifies the other's certificate. Checks in order:

1. The Certificate message has no entry → a responder sends alert `certificate_required` (116). An initiator closes the connection with `PROTOCOL_VIOLATION` (`0x0a`) and no alert when the CertificateVerify arrives.
2. Responder only: a Certificate entry carries extensions → close with `PROTOCOL_VIOLATION` (`0x0a`) and no alert.
3. The Certificate message has more than one entry → alert `unknown_ca` (48).
4. The certificate or credential fails §4.6 or §4.5 → alert `bad_certificate` (42).
5. The credential lacks a full key for tag `1` or tag `3` → alert `access_denied` (49).
6. Initiator only: the credential does not prove the dialed `NodeId` (§4.7) → alert `unknown_ca` (48).
7. The CertificateVerify fails §5.3.

### 5.5 Alerts

QUIC carries each TLS alert as error `CRYPTO_ERROR` `0x0100` + alert (RFC 9001 §4.8).

| Condition | Alert | Sender |
|---|---|---|
| No offered ALPN matches | `no_application_protocol` (120) | Responder |
| The initiator does not list `0xfe24` | `handshake_failure` (40) | Responder |
| The ClientHello's `signature_algorithms` lacks `0xfe65` | `handshake_failure` (40) | Responder |
| A certificate type other than `RawPublicKey` | `handshake_failure` (40) | Either |
| A bad key share (§5.2) | `illegal_parameter` (47) | Receiver of the share |
| CertificateVerify scheme is not `0xfe65` | `illegal_parameter` (47) | Verifier |
| Credential or certificate decoding fails | `bad_certificate` (42) | Verifier |
| The credential lacks a full signing key | `access_denied` (49) | Verifier |
| More than one certificate, or the dialed `NodeId` is not proven | `unknown_ca` (48) | Verifier |
| The initiator's Certificate message has no entry | `certificate_required` (116) | Responder |
| The composite signature fails | `decrypt_error` (51) | Verifier |

## 6. Connection establishment and admission

### 6.1 Endpoint

1. A node binds one UDP socket per bind address. The application supplies the bind addresses (§9.3).
2. A node sets IPv6 sockets to IPv6-only.
3. A node maps an IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) to the IPv4 address before it uses a remote address. It maps no other address.
4. Until the application installs an admission hook, and from the start of shutdown (§6.8), a node runs no admission. It answers an Initial datagram for an unknown connection with a stateless reset (RFC 9000 §10.3), at most one per 20 ms, and drops a packet with an unsupported version. The initiator holds no reset token yet, so it discards the reset, and its dial attempt ends at its deadline.

### 6.2 QUIC-level admission

A responder runs QUIC-level admission once for each connection attempt, before any TLS work.

Before admission, the responder handles a new connection attempt as RFC 9000 requires. It runs no admission in these cases (checked in this order):

- the Initial datagram is shorter than 1,200 B → drop;
- `max_incoming` attempts on the socket await a decision → drop;
- the Destination Connection ID is shorter than 8 B → CONNECTION_CLOSE with `PROTOCOL_VIOLATION` (`0x0a`) in an Initial packet;
- the Initial packet's header protection fails, or its reserved bits are nonzero → drop;
- the token is a Retry token of this node that names another remote IP address or port, or is more than 15 s old → CONNECTION_CLOSE with `INVALID_TOKEN` (`0x0b`) in an Initial packet.

The responder passes these inputs to the admission hook:

- the remote address, mapped as in §6.1;
- whether a valid Retry token validated the address;
- the number of pending handshakes on the node, over all sockets;
- the number of pending handshakes in the remote's pending group.

Checks in order:

1. The admission hook decides: accept, refuse, retry or ignore. 02 defines Zakura's decision rules.
2. If the decision is accept, `max_pending_per_ip` is set, and the pending group holds at least `max_pending_per_ip` pending handshakes → refuse.
3. If the decision is accept, the address is unvalidated, `retry_threshold` is set, and the node holds at least `retry_threshold` pending handshakes → retry.
4. If the decision is accept and no inbound QUIC connection slot is free (§7.5) → refuse.
5. If the decision is accept, the responder starts the QUIC connection from the first packet. If QUIC or TLS rejects that packet, the responder sends the CONNECTION_CLOSE that QUIC produces, if any, and the attempt ends.

| Decision | Responder action on the wire |
|---|---|
| Accept | Continues the handshake. The attempt becomes a pending handshake. |
| Refuse | Sends CONNECTION_CLOSE with `CONNECTION_REFUSED` (`0x02`) in an Initial packet. Keeps no state. |
| Retry | Sends a Retry packet with a token (RFC 9000 §8.1.2). Keeps no state. If the attempt already carries a valid token, the responder refuses instead. |
| Ignore | Sends nothing. |

The responder keeps no record of refused, retried or ignored attempts.
Each later Initial datagram of such an attempt starts a new attempt and a new admission.

Admission hook contract:

1. The transport calls the hook's decision once per attempt.
2. For an accept that checks 2 to 5 overturn, the transport calls the hook's cancel once, so the hook can return what it charged.
3. For each pending handshake, the transport calls the hook's finish once, when the pending handshake ends. Finish reports whether the application received the connection.
4. The hook names the pending group for an address.
5. The hook may report an IP as banned (§6.7).

### 6.3 Retry and address validation

1. A responder encrypts Retry tokens with a key it draws at startup. A Retry token names the remote IP address and port it was issued to, and is valid for 15 s.
2. A responder treats a token that it cannot decrypt as no token.
3. An attempt that carries a valid Retry token is validated at admission.
4. A responder validates any other address when it first decrypts a Handshake packet from that address (RFC 9000 §8.1).

### 6.4 Amplification allowance and hello padding

Responder rules:

1. Before address validation, a responder MUST NOT send more than its amplification allowance.
2. Before address validation, a responder counts only datagrams from the address of the first datagram. It drops datagrams from any other address without processing them.
3. Before address validation, a responder sends one datagram per send call. It holds a datagram until the allowance covers all of it.

The hello and the first flight:

- A ClientHello with a 1,600 B key share fills two Initial datagrams of 1,200 B. They give the responder an allowance of 7,200 B.
- The responder's first flight carries a 1,600 B key share, a 2,026 B certificate and a 3,373 B composite signature. It is about 7.9 KB, which exceeds 7,200 B.

Initiator rules:

1. When the initiator has sent its whole ClientHello in at least two datagrams and has received no datagram, it SHOULD send one hello padding datagram: an Initial packet with a PING frame, padded to 1,200 B.
2. The initiator considers rule 1 once per connection, after its first send pass that leaves nothing more to send. It sends no hello padding datagram if the ClientHello fits one datagram or if a datagram from the responder arrived first.

Reason: the third datagram raises the allowance to 10,800 B, so the responder sends its first flight at once and the handshake completes in one round trip.
Without it, the handshake takes a second round trip.

### 6.5 Inbound handshake

1. A pending handshake has a deadline of `handshake_timeout_secs` (10 s by default) from accept. At the deadline the responder closes the connection with reason `handshake abandoned` (§8.1).
2. When a pending handshake fails, the responder keeps it counted until the connection has closed, for at most 3 s.
3. When the handshake completes without a peer credential or an ALPN, the responder closes the connection with reason `identity`.
4. Otherwise the responder hands the connection to the application while the pending handshake still counts. The pending handshake then ends.

Reason: rule 4 leaves no moment in which the connection counts neither as pending nor in the application's own accounting.

### 6.6 Dialing

A dial names a `NodeId`, a list of addresses, an ALPN list and a ceiling: whole or discovery (§7.5).

Checks and steps in order:

1. The ALPN list is empty → error `AlpnMismatch`.
2. The node's own credential proves the `NodeId` (§4.7) → error `SelfDial`.
3. The node is shutting down → error `Endpoint`.
4. The node maps each address (§6.1), removes duplicates, and keeps addresses whose family has a bound socket. No address remains → error `NoUsableAddress`.
5. The node keeps the first `N` addresses. `N` is the ceiling's size when no slot is held (§7.5). `N` is `0` → error `ConnectionLimit`.
6. The node claims one live QUIC connection slot per address in one atomic step. The claim fails → error `ConnectionLimit`.
7. The node builds the TLS client configuration for the dialed `NodeId` and the ALPN list. Building fails → error `Tls`, and the node frees the claimed slots.
8. The node starts attempt `i` (counting from 0) `i × dial_stagger_ms` after the dial starts. Each attempt uses the socket of its address family. An attempt fails `handshake_timeout_secs` after its own start. QUIC can refuse an address, for example port `0`; that attempt then fails with error `Endpoint`. A failed attempt does not start the next one early.
9. The first attempt to complete its handshake wins. The node drops every other attempt. An attempt that has not started sends nothing and frees its slot at once. An attempt that has started closes with reason `handshake abandoned`, or `all handles dropped` if its handshake had also completed. Its slot becomes a closing slot (§7.5).
10. The initiator checks the winner again: the credential MUST prove the dialed `NodeId` (else close with reason `identity`), and an ALPN MUST be negotiated (else close with reason `alpn`).
11. If every attempt fails, the dial returns the highest-ranked error (§8.2).

The transport records the winner's address as the connection's admitted address.

### 6.7 Path migration

1. A responder allows the initiator's address to change (RFC 9000 §9).
2. A connection's admitted address does not change. 02 keys its limits on it.
3. After the handshake completes, a node compares the peer's current IP with the IP it saw last, at each wakeup of the connection task (§7.6). When the IP changed, the node asks the admission hook whether the new IP is banned. While the IP differs from the admitted one, the node asks again every 10 s. If the hook reports the IP as banned, the node closes the connection with reason `banned path`.
4. On a wildcard bind, a node polls its network interfaces every 5 s. When the interface list changes, the node tells each connection that its local address may have changed. The node does not rebind the socket.

### 6.8 Shutdown

1. The node stops accepting connection attempts.
2. Each connection closes with reason `endpoint shutdown`.
3. The node waits up to 3 s for closing connections to drain, then stops.

## 7. Local policy

### 7.1 Congestion control

`congestion_controller` selects `cubic` (the default) or `new_reno`.
Both start at `initial_window_bytes` (512 KiB by default).
Loss detection follows RFC 9002 with packet threshold 3, time threshold 9/8, initial RTT 333 ms and persistent congestion threshold 3.

The `cubic` controller follows RFC 9438 with `β = 0.7` and `C = 0.4`, and with these rules:

1. Slow start: while the window is below `ssthresh`, each ACK adds the acknowledged bytes to the window.
2. An ACK changes the window only if it is not application-limited and acknowledges a packet sent after the current recovery period began.
3. The congestion-avoidance epoch excludes idle time:
   - an application-limited ACK moves the epoch start forward by the time since the previous ACK;
   - after the path drained (no bytes in flight), the next ACK ends the drain. If that ACK is not application-limited, it moves the epoch start forward by the time from the drain to the acknowledged packet's send time;
   - the epoch start never moves past the current time.
4. Congestion avoidance:
   - `W_est += α × acked / W × MSS`, with `α = 3(1 − β)/(1 + β)` while `W_est < W_max`, else `α = 1`;
   - if `W_cubic(t) < W_est`, the window becomes `max(W, W_est)`;
   - otherwise the target is `W_cubic(t + RTT)`, clamped to `[W, 1.5 W]`, and the window grows by `(target − W) / W × acked`, in whole MSS steps;
   - `MSS` is the current path MTU, and `RTT` the smoothed RTT.
5. Loss, at most once per recovery period:
   - fast convergence: `W_max = W × (1 + β) / 2` if `W < W_max`, else `W_max = W`;
   - `ssthresh = max(β × W, min(floor, W))`, where `floor = max(min_window_bytes, 2 × MSS)`; then `W = ssthresh`;
   - a loss never raises the window.
6. Persistent congestion: the window drops to `2 × MSS`, ignoring `min_window_bytes`, and slow start restarts.
7. An MTU increase raises the window to at least `2 × MSS`.

`min_window_bytes` applies only to `cubic`. Configuration with `new_reno` and `min_window_bytes` fails validation.

### 7.2 Receive windows and credit holds

1. The connection receive window starts at `receive_window_bytes`. The application may change it with a limits update. 02 sets Zakura's values.
2. The stream receive window is `stream_receive_window_bytes`. Zakura raises it to the largest receive share of any stream kind (02).
3. The transport takes bytes from QUIC, and so returns receive credit, only when the application reads. One read takes at most 256 KiB. A read asks for at least 64 KiB.
4. After reading bytes, the application may hold them: a credit hold of `H` bytes on a stream.
   - The hold takes effect with the stream's next read, stop or drop request, so it applies before that read returns credit.
   - The transport sets the applied window to `window − (held − released)`, where `held` and `released` are the connection's running totals of held and released bytes.
   - Dropping a hold releases its bytes.
5. A smaller applied window takes effect at once. QUIC cannot withdraw credit it granted, so later reads repay the difference before the node sends more MAX_DATA.
6. A larger applied window takes effect at once if the change comes from a limits update or a timer, if it grows by at least `max(window / 8, 1)` bytes, or if the applied window is at most half the window. Otherwise it takes effect within 10 ms.

Reason: rule 6 avoids one MAX_DATA frame per released frame.

### 7.3 Local send priority and the unsent low watermark

1. Each send stream has a local send priority. It starts at `0`. The application sets it from the 00 registry.
2. QUIC sends stream data in descending local send priority order, and round-robin among streams of equal priority.
3. When the send window frees up, the transport resumes waiting writers in descending local send priority order. Writers of equal priority keep QUIC's order.
4. A send stream may queue up to 64 KiB of writes in the transport before the writer waits.
5. When `unsent_low_watermark_bytes` is set to `w`, the transport sets QUIC's send window to `min(send_window_bytes, max(cwnd, bytes in flight) + w)` at each wakeup of the connection task (§7.6). Writes beyond that window wait in the transport, where rule 3 orders them.

Reason: rule 5 keeps bulk data queued in the transport, where a higher-priority write can still go first.

### 7.4 Datagram and queue bounds

1. Linux sockets read up to 32 datagrams per receive call into 64 KiB buffers (2 MiB per socket). Other systems read one datagram per call.
2. The transport drops a received datagram, or GRO segment, longer than 1,472 B before it copies the datagram.
3. The transport copies each datagram and each GRO segment into its own buffer.
4. Each connection queues at most 16 MiB of received datagrams; a closing connection queues at most 64 KiB. The transport drops datagrams beyond the bound.
5. Each socket queues at most 256 MiB of received datagrams over all its connections. The transport drops datagrams beyond the bound.
6. Each socket holds at most `max_incoming` undecided connection attempts, `incoming_buffer_bytes` of datagrams per attempt and `incoming_buffer_total_bytes` over all attempts.

The bounds in rules 1, 5 and 6 apply per socket; a node with two sockets has twice the bound.

### 7.5 QUIC connection slots and pending handshakes

The transport keeps node-wide counts over all sockets:

- live: connections and dial attempts that hold a live QUIC connection slot;
- inbound: live slots taken by accepted connection attempts;
- closing: closing connections;
- pending handshakes, in total and per pending group.

One atomic word holds live and inbound, so every claim sees both counts at the same instant.

The application supplies four ceilings (§9.3): `max_connections` (`M`), `max_inbound_connections` (`I`), `dial_reserve` (`R`) and `max_closing_connections` (`C`).

| Claim | Condition |
|---|---|
| Accept | `inbound < I` and `live < M − R` |
| Dial, whole ceiling | `live + attempts ≤ M` |
| Dial, discovery ceiling | `live + attempts ≤ M − R − (1 if inbound < I, else 0)` |

Reason: inbound connections never take the dial reserve, and discovery dials leave one place for inbound connections and the dial reserve for maintained dials.

Closing:

1. When a connection closes, it releases all stream state: it accepts every unaccepted peer stream, stops every receive half and resets every send half with code `0`. These steps free buffers. They send nothing after CONNECTION_CLOSE.
2. If `closing < C`, the connection moves its slot from live to closing. It drops the datagrams queued under the live bound, and its queue bound becomes 64 KiB. It keeps the closing slot until it drains, for at most 3 s.
3. If `closing = C`, the connection frees its state at once and skips the draining period.

A pending handshake counts from accept until it ends (§6.5).

### 7.6 Driver behavior

1. One task per socket owns that socket's QUIC endpoint state. One task per connection owns that connection's QUIC state. No lock guards either.
2. A socket task serves, in order: endpoint events, commands, finished connection tasks, the close deadline, counter flushes, then socket reads. One wakeup makes at most 32 receive calls. It makes no further receive call once it has handled 64 datagrams or GRO batches, so it handles at most 95. One wakeup handles at most 64 endpoint events.
3. A connection task serves, in order: events from its socket task, local commands, the shutdown signal, timers, network changes, socket changes, credit releases and samples, then received datagrams. One wakeup handles at most 64 local commands or 64 received datagrams. One send pass first sends any held datagram (rule 4 and §6.4 rule 3), then at most 20 more transmits. A transmit is one send call: one datagram, or with GSO up to 10 datagrams that share one segment size (a segmented batch). Before address validation, a transmit is one datagram (§6.4 rule 3).
4. A connection task holds a datagram whose send would block, and sends it when the socket is writable. The transport drops a datagram whose send would block in three cases: a stateless response from the socket task; the rest of a segmented batch after a per-datagram retry (rule 6) sent at least one datagram; and every datagram that a connection produces while a rebind (rule 7) runs.
5. Every other send error drops that datagram, and the socket stays open. For errors other than `EMSGSIZE`, `EADDRNOTAVAIL`, `EINVAL`, `ENETUNREACH` and `EHOSTUNREACH`, the connection also logs a warning, at most once per 60 s.
6. Three `EIO` errors in a row on segmented sends disable GSO on that socket. The transport retries each failed batch one datagram at a time.
7. A receive error other than `EWOULDBLOCK`, `EINTR` or `ECONNRESET` is fatal. After a fatal receive error, the transport rebinds the same address once, after waiting up to 1 s for senders to release the old socket. A second fatal receive error within 60 s of the rebind, or a failed rebind, stops the socket. Send errors never rebind or stop a socket.
8. The node requests socket buffers of `recv_buffer_bytes` and `send_buffer_bytes`, and logs a warning if the system grants less.
9. Path MTU discovery starts at `initial_mtu` (1,200 B) and probes up to 1,452 B every 600 s. It runs only if `mtu_discovery` is `true` and the system accepts `IP_PMTUDISC_PROBE` on an IPv4 socket, or `IPV6_PMTUDISC_PROBE` on an IPv6 socket.
10. On Linux, the node reads the kernel's UDP drop counters every `kernel_drop_poll_secs`.

## 8. Closes and errors

### 8.1 Connection closes the transport sends

Every close below uses application error code `0`. 02 names code `0` the neutral close.
Before the handshake completes, QUIC sends an application close in Initial and Handshake packets as CONNECTION_CLOSE (`0x1c`) with `APPLICATION_ERROR` (`0x0c`) and an empty reason phrase (RFC 9000 §10.2.3). The code `0` and the reason phrase travel only in 1-RTT packets, which a node sends once it has 1-RTT keys. A peer that cannot yet read 1-RTT packets sees no reason phrase.

| Reason phrase | Sender | Trigger |
|---|---|---|
| `handshake abandoned` | Either | The application dropped a connection before its handshake completed: a losing dial attempt, or a dial attempt or pending handshake past its deadline. |
| `all handles dropped` | Either | The application dropped every handle to an established connection. |
| `endpoint shutdown` | Either | The node shuts down (§6.8). |
| `identity` | Initiator | The winning attempt's credential does not prove the dialed `NodeId` (§6.6). The TLS verifier normally catches this first. |
| `identity` | Responder | The completed handshake has no peer credential or no ALPN (§6.5). |
| `alpn` | Initiator | The winning attempt has no negotiated ALPN (§6.6). |
| `banned path` | Either | The peer moved to an IP that the admission hook reports as banned (§6.7). |

The transport also produces:

- `CONNECTION_REFUSED` (`0x02`) for a refused connection attempt (§6.2);
- `CRYPTO_ERROR` for a TLS alert (§5.5);
- `CRYPTO_BUFFER_EXCEEDED` (`0x0d`) for CRYPTO data beyond the CRYPTO buffer (§3.4);
- `PROTOCOL_VIOLATION` (`0x0a`) and `INVALID_TOKEN` (`0x0b`) for the first packets that §6.2 rejects before admission, and `PROTOCOL_VIOLATION` for the Certificate errors of §5.4 that carry no alert;
- a silent close at the idle timeout (RFC 9000 §10.1).

The application may close a connection with its own code and reason. 02 lists those.

### 8.2 Dial errors

A dial that fails returns one local error.
When every attempt fails, the dial returns the error of highest rank. Among equal ranks it returns the error of the attempt that failed first.

| Error | Rank | Cause |
|---|---:|---|
| `ConnectionLimit` | 7 | No QUIC connection slot (§6.6) |
| `AlpnMismatch` | 6 | Alert 120 received or sent, an empty ALPN list, or no negotiated ALPN |
| `WrongIdentity` | 5 | Alert 42, 46, 48 or 51 received or sent, or the dialed `NodeId` not proven |
| `Refused` | 4 | `CONNECTION_REFUSED` received |
| `Transport` | 3 | Any other connection error, including alerts 40, 47, 49 and 116 |
| `HandshakeTimeout` | 2 | The attempt reached `handshake_timeout_secs` |
| `Endpoint`, `Tls` | 1 | The node is shutting down, the attempt's socket stopped (§7.6 rule 7), QUIC refused the address (§6.6 step 8), or the node's TLS configuration failed |
| `SelfDial`, `NoUsableAddress` | 0 | §6.6 checks 2 and 4 |

The application acts on these errors. For example, discovery ([03](03-reactor-discovery.md), section "Dialing") and the upgrade dial ([09](09-node-integration-and-dual-stack.md), section "ALPN floor") back off for 600 s after `AlpnMismatch`.

## 9. Constants and configuration

### 9.1 Constants

| Name | Value | Use |
|---|---:|---|
| QUIC version | `0x00000001` | §3.1 |
| `max_udp_payload_size` | 1,472 B | §3.3, §7.4 |
| `active_connection_id_limit` | 5 | §3.3 |
| `min_ack_delay` | 1,000 µs | §3.3 |
| Minimum Initial datagram | 1,200 B | §3.4 |
| CRYPTO buffer | 16,384 B | §3.4 |
| `SEND_WARNING_INTERVAL` | 60 s | §7.6 |
| `MAX_NODE_KEYS` | 32 | §4.2, §4.5 |
| Key list size | 35 to 1,089 B | §4.2 |
| Key tags | `1` Ed25519, `2` retired, `3` ML-DSA-65 | §4.2 |
| `FINGERPRINT_ONLY_FLAG` | `0x8000` | §4.5 |
| `MAX_CREDENTIAL_KEY_BYTES` | 2,592 B | §4.5 |
| `MAX_CREDENTIAL_BYTES` | 10,385 B | §4.5 |
| `MAX_EARLIER_NODE_IDS` | 30 | §4.7 |
| `ML_DSA_65_KEY_BYTES` | 1,952 B | §4.1, §4.5 |
| `ML_DSA_65_SIGNATURE_BYTES` | 3,309 B | §5.3 |
| `COMPOSITE_SIGNATURE_BYTES` | 3,373 B | §5.3 |
| `X25519_MLKEM1024` | `0xfe24` | §5.2 |
| `COMPOSITE_SCHEME` | `0xfe65` | §5.3 |
| Personalization strings | `Zakura_MLDSA65v1`, `Zakura_KeyFpr_v1`, `Zakura_NodeId_v1` | §4.1, §4.3, §4.4 |
| ML-DSA context strings | `Zakura TLS 1.3 Ed25519+ML-DSA-65 v1`, `Zakura node record ML-DSA-65 v1` | §5.3, §4.8 |
| Certificate OID | `2.25.141156145174207769675414719167485054362` | §4.6 |
| Retry token lifetime | 15 s | §6.3 |
| Hello padding datagram | 1,200 B, at most one per connection | §6.4 |
| Failed-handshake hold | 3 s | §6.5 |
| Path re-check interval | 10 s | §6.7 |
| `INTERFACE_POLL` | 5 s | §6.7 |
| `SHUTDOWN_DRAIN` | 3 s | §6.8, §7.5 |
| `BETA_CUBIC`, `C_CUBIC`, `MAX_TARGET_GROWTH` | 0.7, 0.4, 1.5 | §7.1 |
| Loss detection | packet threshold 3, time threshold 9/8, initial RTT 333 ms, persistent congestion threshold 3 | §7.1 |
| `READ_BATCH_BYTES` | 256 KiB | §7.2 |
| `READ_AHEAD_BYTES` | 64 KiB | §7.2 |
| `CREDIT_FLUSH_DELAY` | 10 ms | §7.2 |
| `WRITE_AHEAD_BYTES` | 64 KiB | §7.3 |
| `RECV_BUFFER_BYTES`, Linux `RECV_BATCH` | 64 KiB, 32 | §7.4 |
| `CONNECTION_QUEUE_BYTES` | 16 MiB | §7.4 |
| `CLOSING_QUEUE_BYTES` | 64 KiB | §7.4, §7.5 |
| `SOCKET_QUEUE_BYTES` | 256 MiB | §7.4 |
| `MAX_RECVS_PER_WAKEUP`, `MAX_RECV_MESSAGES_PER_WAKEUP`, `MAX_EVENTS_PER_WAKEUP` | 32, 64, 64 | §7.6 |
| `MAX_INPUTS_PER_WAKEUP`, `MAX_TRANSMITS_PER_WAKEUP` | 64, 20 | §7.6 |
| `GSO_EIO_LIMIT`, `MAX_GSO_SEGMENTS` | 3, 10 | §7.6 |
| Rebind wait, `REBIND_WINDOW` | 1 s, 60 s | §7.6 |
| MTU discovery | upper bound 1,452 B, interval 600 s | §7.6 |

### 9.2 Configuration: `[network.zakura.quic]`

| Key | Default | Range | Use |
|---|---|---|---|
| `recv_buffer_bytes` | 7,340,032 (7 MiB) | 64 KiB to 1 GiB | §7.6 |
| `send_buffer_bytes` | 7,340,032 (7 MiB) | 64 KiB to 1 GiB | §7.6 |
| `congestion_controller` | `cubic` | `cubic`, `new_reno` | §7.1 |
| `initial_window_bytes` | 524,288 (512 KiB) | 14,720 B to 16 MiB; unset: 12,000 B | §7.1 |
| `min_window_bytes` | unset | 14,720 B to 16 MiB; `cubic` only | §7.1 |
| `stream_receive_window_bytes` | 16,777,216 (16 MiB) | 64 KiB to 256 MiB | §3.3, §7.2 |
| `receive_window_bytes` | 33,554,432 (32 MiB) | 64 KiB to 1 GiB | §3.3, §7.2 |
| `send_window_bytes` | 33,554,432 (32 MiB) | 64 KiB to 1 GiB | §7.3 |
| `unsent_low_watermark_bytes` | unset | 16 KiB to `send_window_bytes` | §7.3 |
| `ack_frequency` | `false` | | §3.3 |
| `idle_timeout_secs` | 150 | 30 to 600; greater than 3 × `keep_alive_interval_secs` | §3.3 |
| `keep_alive_interval_secs` | 10 | 1 to 60 | §3.4 |
| `gso` | `true` | | §7.6 |
| `initial_mtu` | 1,200 | 1,200 to 1,500 | §7.6 |
| `mtu_discovery` | `true` | | §7.6 |
| `handshake_timeout_secs` | 10 | 2 to 60; unset: only the idle timeout applies | §6.5, §6.6 |
| `max_incoming` | 65,536 | 16 to 65,536 | §6.2, §7.4 |
| `incoming_buffer_bytes` | 10,485,760 (10 MiB) | 4,096 B to 10 MiB | §7.4 |
| `incoming_buffer_total_bytes` | 104,857,600 (100 MiB) | `incoming_buffer_bytes` to 100 MiB | §7.4 |
| `max_pending_per_ip` | unset | 1 to 64 | §6.2 |
| `retry_threshold` | 8 | 0 to `max_incoming`; `0` retries every unvalidated attempt | §6.2 |
| `dial_stagger_ms` | 250 | 0 to 5,000 | §6.6 |
| `kernel_drop_poll_secs` | 10 | 1 to 300 | §7.6 |

A node rejects unknown keys in this table.

### 9.3 Values the application supplies

The endpoint's `max_connections` counts every live QUIC connection. It is not the `[network.zakura] max_connections` configuration key, which counts ordinary connection slots only (92 by default).
[02](02-handshake-sessions-and-regulation.md), section "Connection slots, the outbound reserve and the dial reserve", derives each value below.

| Value | Zakura's value |
|---|---|
| Bind addresses | `[network.zakura] listen_addr`, default `0.0.0.0:8234` ([09](09-node-integration-and-dual-stack.md)). Only code can set no address; the endpoint then binds `127.0.0.1:0` and `[::1]:0`. |
| `max_bidi_streams` | The local open-stream limit, 1,024 (02) |
| `max_connections` | The row "Live QUIC connections" of 02 |
| `max_inbound_connections` | The row "Inbound QUIC connections" of 02 |
| `dial_reserve` | The row "Dial reserve" of 02 |
| `max_closing_connections` | The row "Closing QUIC connections" of 02 |
| ALPN list | The 00 registry |
| Admission hook | 02 |
| Connection and stream receive windows | 02 |

## 10. Invariants

1. Every `NodeId` a credential proves is the hash of a prefix of its key list that holds full keys for both signing tags.
2. A dial completes only with a peer whose credential proves the dialed `NodeId`.
3. A node never completes a dial to a `NodeId` its own credential proves.
4. Before address validation, a responder sends at most three times the bytes it received from the attempt's address.
5. A responder does no TLS work for a connection attempt that QUIC-level admission does not accept.
6. `live ≤ max_connections`, `inbound ≤ max_inbound_connections` and `closing ≤ max_closing_connections` hold at all times.
7. An accept never leaves fewer than `dial_reserve` live slots free.
8. A dial claims a slot for every attempt before it sends the first packet, or it sends nothing.
9. For each accept decision, the admission hook receives one cancel or, when the pending handshake ends, one finish. It never receives both.
10. When `handshake_timeout_secs` is set, every pending handshake ends within `handshake_timeout_secs` plus 3 s. When it is unset, the idle timeout bounds the handshake instead.
11. A connection queues at most 16 MiB of received datagrams, and at most 64 KiB once closing. A socket queues at most 256 MiB.
12. A closing connection holds no stream buffers.
13. While credit holds are active, the receive credit the node grants never exceeds the connection receive window minus the held bytes not yet released.
14. A loss never raises the congestion window.
15. The node sends no datagram from a connection after it sends CONNECTION_CLOSE, except the CONNECTION_CLOSE retransmissions RFC 9000 §10.2.1 allows.

## Appendix A. Source map

Paths are relative to the repository root at `f4df2a7e43`.

| Section | Code |
|---|---|
| §3.1 to §3.4 | `crates/zakura-quic/src/config.rs` (`QuicConfig::transport_config`, `apply_server_limits`, `endpoint_config`); `quinn-proto` 0.11.19 `TransportParameters::new` |
| §3.2 | `crates/zakura-quic/src/tls/mod.rs`; `crates/zakura-network/src/zakura/handshake.rs` (`P2P_V2_ALPN`, `supported_p2p_v2_alpns`) |
| §3.5 | `crates/zakura-quic/src/stream.rs` (`SendStream`, `RecvStream`); `driver/connection.rs` (`on_stopped`) |
| §4.1 | `crates/zakura-quic/src/key.rs` (`NodeKey`, `NodeKey::verify_strict`, `NodeSecretKey`); `composite.rs` (`ml_dsa_seed`, `MlDsaSigningKey::from_identity_seed`) |
| §4.2 to §4.4, §4.7 | `crates/zakura-quic/src/key_list.rs` (`NodeKeyList`, `NodeId`, `ids_of_lists_keeping`); `key.rs` (`decode_key_text`) |
| §4.5, §4.6 | `crates/zakura-quic/src/credential.rs` (`NodeCredential`, `CredentialKey`, `to_spki`, `from_spki`) |
| §4.8 | `crates/zakura-quic/src/composite.rs`, `credential.rs` (`verify_record_ml_dsa_65`) |
| §4.10 | `crates/zakura-network/src/config.rs` (`zakura_secret_key`, `load_or_generate_zakura_secret_key`, `pin_stable_zakura_identity`); `config/cache_dir.rs` |
| §5.1, §5.4 | `crates/zakura-quic/src/tls/mod.rs`, `tls/verifier.rs`, `tls/resolver.rs` |
| §5.2 | `crates/zakura-quic/src/tls/hybrid.rs`, `tls/mlkem.rs` |
| §5.3 | `crates/zakura-quic/src/key.rs` (`NodeSecretKey::sign_composite`); `composite.rs` (`verify`) |
| §6.1, §6.2, §6.6 | `crates/zakura-quic/src/endpoint.rs` (`Acceptor`, `Admit`, `IncomingInfo`, `decide`, `PendingTable`, `connect_with_limit`, `finish_dial`); `driver/endpoint.rs` (`on_incoming`) |
| §6.3 | `crates/zakura-quic/src/tls/address_validation.rs` |
| §6.4 | `crates/zakura-quic/src/driver/connection.rs` (`HandshakeAllowance`, `pad_hello`) |
| §6.5 | `crates/zakura-quic/src/endpoint.rs` (`inbound_handshake`) |
| §6.7, §6.8 | `crates/zakura-quic/src/driver/connection.rs`, `driver/endpoint.rs`, `endpoint.rs` |
| §7.1 | `crates/zakura-quic/src/cubic.rs`, `congestion.rs` |
| §7.2, §7.3 | `crates/zakura-quic/src/stream.rs` (`hold_credit`, `CreditHold`, `set_priority`); `driver/connection.rs` (`apply_receive_window`, `serve_writable`, `apply_send_window`) |
| §7.4, §7.6 | `crates/zakura-quic/src/driver/mod.rs`, `driver/endpoint.rs`, `socket.rs`, `sys.rs` |
| §7.5 | `crates/zakura-quic/src/endpoint.rs` (`ConnectionSlots`, `DialCeiling`) |
| §8 | `crates/zakura-quic/src/error.rs` (`ConnectError`), `driver/connection.rs` |
| §9.2 | `crates/zakura-quic/src/config.rs` |
| §9.3 | `crates/zakura-network/src/zakura/handler.rs` (`quic_bind_config`, `native_bind_addrs`, `with_reactor_shares`) |

## Appendix B. Implementation notes

1. **Draft versions.** The Zakura responder also accepts QUIC draft versions 29 to 34 (`0xff00001d` to `0xff000022`), the default list of `quinn-proto`. This spec requires only version 1. A responder need not accept the drafts.
2. **Banned paths are inert.** Zakura's admission hook never reports an IP as banned, so the `banned path` close (§6.7) never happens in production. This spec keeps the rule because the transport implements it.
3. **Alert 49.** A credential without a full key for a signing tag draws `access_denied` (49). The dialer classifies it as `Transport`, not `WrongIdentity`. This spec requires alert 49.
4. **Key file regeneration.** An unparsable key file gives an ordinary node a new identity without stopping startup (§4.10, rule 5). Only a Miner Mesh gateway refuses.
5. **Stream receive window floor.** Zakura advertises the larger of `stream_receive_window_bytes` and the largest stream-kind receive share. At default settings the block-sync share is the largest, so the configured 16 MiB has no effect.
6. **Defensive re-checks.** The initiator's `identity` and `alpn` closes (§6.6, step 10) repeat checks that TLS already made. A conformant peer never triggers them.
7. **Retry key.** A node draws a new Retry token key at each start, so a restart invalidates outstanding tokens.
8. **Incoming bounds are inert.** The responder decides each connection attempt before it reads the next datagram. At most one attempt awaits a decision, and no datagram waits for one. `max_incoming`, `incoming_buffer_bytes` and `incoming_buffer_total_bytes` never bind. This spec keeps the rules because a responder that decides attempts later needs them.

# BPv1 on the v2 network

Peers select version 6 with capability bit 22. Kinds 11, 12 and 13 carry
control, data and metadata respectively. A node advertises this version
alone. A peer outside this protocol cannot switch other peers to a previous
version. Block sync can still fetch a complete block.

## Proposals and verification

The miner prepares a single BP04 commitment. It binds the chain, proposer,
coding parameters and the descriptor root. The descriptor holds three
32-byte digests in order. They cover the recovery roots, source roots and
transaction metadata. A node checks the descriptor against the commitment
before it uses the metadata. It checks the header and coinbase binding before
trusting the announcement.

The proposer packs transactions after the coinbase into 8,192-byte symbols.
A stripe contains 64 source symbols and 68 recovery symbols. The proposer
interleaves symbols across stripes. Receivers can authenticate recovery
symbols using the recovery roots before they receive the transaction list.

The mempool indexes six-byte prefixes of transaction hints. An ambiguous
lookup counts as a miss. A hit remains provisional until the receiver checks
the reconstructed bytes against the source root. A matching hint never
authorizes a spend. The initial grant requests three unseen recovery
symbols per remaining gap, up to 68 per stripe. Receivers can widen their
requests and ask for repairs.

The receiver can start transaction checks while later stripes arrive. It
hands completed results to block verification when assembly ends. The
verifier checks the transaction identity and parent context before reusing
work. The receiver submits the recovered body directly. It needs no second
commitment or W2 encoding. Normal consensus validation decides whether the
node accepts the block.

## Relay and recovery

After checking the header, coinbase binding, descriptor and sections, a
receiver offers the block hash to its other neighbours. A neighbour without
the announcement requests the original sections. These control messages
use tags 11 (offer) and 12 (fetch). The receiver authenticates the original
proposer and directs requests to the announcing neighbour. A node that has
assembled the body can answer repairs while its verifier runs. It encodes
only requested stripes and shares them across requests.

A receiver releases its body claim if setup stalls for 500 ms or the first
repair starts. Block sync can then race the parity job. A disconnect during
setup ends the wait. The receiver limits each peer to two of four active
slots and checks the header against the propagation window before claiming
the body. A fetch tries another offering neighbour after 500 ms of silence
or a disconnect. The receiver can still authenticate a late reply from an
earlier supplier. Once several suppliers can reply, the receiver checks each
section against the descriptor before accepting it. A corrupt reply rules
out that connection for the remaining sections of this setup.
The receiver requests symbols from the peer that supplied the last
missing section. A late announcement can provide a repair route.
After setup fails, the receiver remembers failed announcers and eligible
retries by connection for up to 12 seconds. While a retry is available,
only an eligible connection can reopen that block. The receiver keeps
at most 512 such records.
The node retains at most four offers per pending hash.
Each peer can offer up to four pending hashes. Completed jobs allow two seconds for late repairs.
An active repair can extend that time by one second per 16 MiB of block
data, rounded up. New blocks can still take the slot. Relays check for
CANCEL and FINISH before each repair stripe.

A block can have six concurrent parent reads. Waiting transactions share
a queue bounded by the number of transactions after the coinbase. Each
read can take up to 1,024 transactions. At handoff the verifier takes the
finished results and checks the rest through the normal path.

## Upgrade existing nodes

Upgrade v2 peers together. Every v2 node starts BPv1 automatically.
The default configuration needs no BPv1 section. If you configured
`[network.zakura.bpv1]`, keep only `max_sessions`, `early_peer_bytes_cap`
and `holder_max_loss_ppm`. Remove all other keys before restarting.
The node rejects obsolete keys. Version 6 reserves four active block
slots and derives its worker count from available capacity.

## Build profiles

A normal build keeps the network's 2,000,000-byte block limit. Every profile
uses the same propagation protocol. Only private Regtest builds may raise
the limit. Select the size at compile time, for example with
`ZAKURA_PRIVATE_BLOCK_MB=32 cargo build --locked -p zakura --bin zakurad --features private-block-size`.
Run `zakurad generate` with the matching binary to use the profile defaults.
Explicit values in existing files override those defaults.
Omit the variable for a stock build, even with all features enabled.
Cargo rejects the variable without the feature and rejects unsupported sizes. Use separate target directories if
you need multiple binaries at once. Cargo tracks the variable when rebuilding.

| Block limit in decimal MB | Protocol message limit in MiB | Default QUIC stream window in MiB | Default QUIC send window in MiB |
|---:|---:|---:|---:|
| 2 | 2 | 16 | 32 |
| 8 | 9 | 16 | 32 |
| 32 | 33 | 32 | 44 |
| 128 | 129 | 128 | 176 |
| 256 | 257 | 256 | 352 |

The table gives configuration defaults. The transport derives live stream
credit from the admitted services and their budgets. The handshake starts
with smaller windows. The memory planner accounts for per-session credit
and the propagation reserve. Check the memory plan before choosing a peer
count for a large private build.

The daemon rejects larger profiles outside Regtest. They require the Zakura
stack and loopback RPC if RPC is enabled. Only the private 256 MB profile raises
the consensus limit from 20,000 to 32,768 signature operations per block.
The historical workload used 32,039 signature operations per block.
All other profiles keep the limit of 20,000.

## Recover recent blocks after a disk error

The node writes older non-finalized block bodies to temporary files to bound
memory use. A failed write keeps the body in memory. If the node cannot read
a stored body or its checksum fails, the node logs the error and
panics. Check the state disk for I/O errors and free space.
Restart the node after fixing the disk problem. It can fetch recent blocks
again from peers. Leave the finalized database in place.

## Private build defaults and host settings

The 128 and 256 MB profiles start QUIC with a 2 MiB congestion window,
a 2 MiB unsent low watermark and a 32 MiB UDP receive buffer request.
Smaller profiles start at 512 KiB, leave the watermark unset and request
7 MiB. The 128 and 256 MB profiles disable extra block sync requests above
the congestion window. They cap the window at 128 and 256 MiB respectively.
A frame retains its stall timeout and a total deadline. Each MiB above
2 MiB adds one second to the total, rounded up.

| Block limit in decimal MB | Pool cost units | Standard data output limit in bytes | RPC response limit in MiB |
|---:|---:|---:|---:|
| 2 | 80,000,000 | 83 | 50 |
| 8 | 100,000,000 | 320,000 | 50 |
| 32 | 400,000,000 | 320,000 | 80 |
| 128 | 1,600,000,000 | 320,000 | 320 |
| 256 | 3,200,000,000 | 320,000 | 640 |

The larger profiles scale pool cost from the 256 MB trial and allow its
large data outputs. RPC responses need room for hexadecimal encoding.
These values describe policy and buffer limits. They do not relax proof
or signature checks.

The 2, 8, 32, 128 and 256 MB profiles default to 36, 36, 16, 8 and 8
general read workers respectively. The eight-worker minimum allows six
parent reads alongside two other requests. The block serving pool uses
up to 24, 24, 8, 2 and 1 workers respectively to limit concurrent serving
reads to 256 MB of encoded blocks. Each profile reserves four workers
for block verification. The stock profile keeps these three pools within
64 workers. The `read_concurrency_limit` setting covers all three pools.
Lower limits reduce the serving share to keep eight general reads when
possible. A stock limit of 32 gives 17 general, 11 serving and four
verification reads. Limits below six still allow one general read, one serving read and four
verification reads. Four control workers and four retained chain-tip blocks
bring the stock parser budget to 2,016 MB.

The 256 MB trials used 32 virtual CPUs per host and one Rayon worker per
virtual CPU. The hosts used jemalloc with eight arenas and transparent huge
pages. Linux allowed 64 MiB each for socket receive and send buffers and
4 MiB for ancillary data. The network device backlog allowed 250,000
packets. Hosts used fq_codel and TCP CUBIC. The operator cleared
`xps_cpus` on transmit queues to reduce reordering. The daemon does not
alter these host settings. Check the actual socket buffer grants in the
startup log before interpreting throughput. The trial limits of 88
connections and 96 BPv1 sessions reflected the fleet topology. Production
uses the node memory plan and configured connection limits.

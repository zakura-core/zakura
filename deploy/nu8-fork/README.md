# NU8 Testnet fork

A private network that forks public Testnet at its current tip and activates NU8
two blocks later, for testing NU8 and Bonsai (post-quantum transparent) wallets
against real Testnet history. One command resets it to a fresh copy of public
Testnet, under a new network name and magic, in minutes.

The fork is a configured Testnet. It inherits every public Testnet parameter,
including NU7 at 4,465,026, and changes only these:

| Setting | Why |
| --- | --- |
| `network_name`, `network_magic` | Each reset is a separate network with its own state directory. |
| `activation_heights = { NU8 = tip + 2 }`, `inherit_activation_heights` | NU8 on top of the public upgrade list. |
| `disable_pow = true` | Blocks every 25 s from a timer, with no warm-up after a reset. See [Block pace](#block-pace). |
| `allow_unshielded_coinbase_spends = true` | The faucet pays PQ and transparent addresses straight from coinbase, as on pqnet. |

## Host layout

One host runs everything. Nothing on it is shared with pqnet.

| Unit | What it is |
| --- | --- |
| `nu8-seed` | A public Testnet archive node (stock `zakurad`). It follows public Testnet all the time. |
| `nu8-seed-ztreamer` | A ztreamer index of the seed node. |
| `nu8-fork` | The fork node (`zakurad` from this repository's main branch). |
| `nu8-fork-ztreamer` | The fork's light wallet server, on loopback `:9067`. Caddy serves it over TLS on `:443`. |
| `nu8-fork-miner.timer` | Calls `generate 1` on the fork every 25 s. |
| `nu8-fork-rpc-filter` | The public JSON-RPC on `:18232`, through Caddy: the node's restricted method set without `getblocktemplate`, `submitblock` and `submitsolution`, which would let anyone mine a chain with no proof of work. |
| `nu8-fork-faucet`, `pqnet-faucet` | The web faucets. See [Faucet](#faucet). |

The seed is an archive node because the fork inherits its database. A pruned
database has no transparent address index, so `getaddressutxos` and
`getaddresstxids` fail on it, and Bonsai wallets need both. It also lacks the old
blocks ztreamer indexes from genesis. The public Testnet snapshots are all pruned,
so the seed syncs from genesis once, which takes a few hours.

A reset stops the seed for the few seconds a clone takes. On an XFS volume
(`mkfs.xfs`, reflink is the default) the clone shares extents with the seed
instead of copying them.

## Setup

Build on the host, from a checkout of this repository and of ztreamer:

```sh
# zakurad-seed: a released zakurad, built from its release tag
cargo build --release --locked -p zakura --bin zakurad
install target/release/zakurad /opt/nu8-fork/bin/zakurad-seed
# zakurad-nu8: main
cargo build --release --locked -p zakura --bin zakurad
install target/release/zakurad /opt/nu8-fork/bin/zakurad-nu8
cargo build --release --locked -p zakura-utils --bin pqnet-smoke --features pqnet-smoke
install target/release/pqnet-smoke /opt/nu8-fork/bin/
# in a ztreamer checkout at v0.4.1-nu8 or later. Older ztreamer can't read the
# seven value pools that a node built from main reports.
cargo build --release --locked -p ztreamerd --features bonsai-regtest
install target/release/ztreamerd /opt/nu8-fork/bin/
```

The seed follows public Testnet, so it runs a release. Main schedules NU8 on
public Testnet, and a seed that activates it ahead of the rest of Testnet would
fork off.

Point a DNS name at the host first (the shared fork uses `nu8.valargroup.dev`, an A record
added by hand in Cloudflare's valargroup.dev zone, DNS only so Caddy can get its own
certificate and port 18232 stays reachable). Install Caddy and ufw, mount the state volume at `/mnt/nu8`, copy `fork.toml` to
`/etc/nu8-fork/fork.toml`, fill in `[public]` (with `host`, Caddy gets a
certificate and serves gRPC and the manifest on `:443`), and run:

```sh
./nu8fork.py install                      # writes units and the Caddy site, closes the firewall, starts the seed
./nu8fork.py status                       # wait until the seed is synced
./nu8fork.py reset                        # first generation
```

## Reset

`./nu8fork.py reset` starts the next generation:

1. checks that the seed is synced and its tip is under 20 minutes old,
2. stops the fork, then the seed's index and node,
3. clones the seed's state and index into `/mnt/nu8/fork/gen-<N>`, and restarts the seed,
4. writes the node config with name `Nu8Testnet<N>` and magic `6e38` + N,
5. starts the fork and checks it opened at the seed's tip,
6. mines 102 blocks at once: NU8 activates and the first coinbase matures for the faucet,
7. enables and starts the fork's units, so a reboot brings the generation back, and
   rewrites `/v1/network`.

The faucet is stopped for the reset, since a payment may mine blocks. Old
generations stay on disk under `/mnt/nu8/fork`. A new wallet can take a birthday
after the new seed height. A restored wallet that holds funds from before the fork
keeps its original birthday, so it finds them.

## Faucet

`./nu8fork.py fund <address> [--value <zats>]` pays a Testnet PQ address
(`tutest1…`) or a transparent address from mature coinbase, through
`pqnet-smoke --to`. The next block mines it.

The `nu8-fork-faucet` unit serves the same payment on the web at
`https://<host>/v1/faucet`, and the Networks page has a form for it. Set
`[public] faucet` to that URL so the manifest names it. It pays a fixed
`[faucet] value` per request: one per client IP (an IPv6 /64) and per address
each `cooldown_minutes`, at most `per_client_per_hour` to each, and at most
`per_hour` in total. Payments run one at a time, and a request that arrives
during one gets `503` at once. A failed payment counts against no limit. It
pays from the fork's own anyone-can-spend coinbase, so a reset needs no
refill: every generation's miner funds it from its first block.

```sh
curl -s https://<host>/v1/faucet -d '{"address": "tm…"}'
```

The optional `[devnet_faucet]` section adds a `pqnet-faucet` unit that does the
same for the shared PQ devnet at `https://<host>/v1/devnet-faucet`. It pays
`tm…`, `t2…` or `turegtest1…` addresses from the devnet's own anyone-can-spend
coinbase over its public RPC, so nothing runs on the devnet's host. It picks
the coin itself and passes `--outpoint`, so it never mines there. Right after
a devnet restart it has nothing to pay until block 101.

## Block pace

Measured on 2026-12-07 with forks of Testnet at 4,708,035, on one Mac Studio:

| Mode | Pace | Cost |
| --- | --- | --- |
| `disable_pow` plus a `generate` timer | 34 intervals: mean 24.8 s, median 25 s, max 26 s. NU8 is active the moment the fork starts. | Any P2P peer could replace the chain, so P2P stays on loopback and wallets use ztreamer. Blocks carry no work. |
| Proof of work with the internal miner | 4 intervals in 15 minutes: 451 s, 16 s, 387 s, 16 s. Each block after a minimum-difficulty one waits for the next 450-second gap, while difficulty (about 60 after the first) falls slowly. | One CPU core per mining node, and a warm-up of hours after every reset. |

`target_difficulty_limit` does not help on its own: the inherited Testnet
difficulty (about 99,500 at the fork point) still applies until the
minimum-difficulty rule lowers it.

## Proof of work

With `proof_of_work = true` the fork keeps proof of work, takes P2P peers on
`[node] p2p`, and mines with `zakurad`'s internal miner on this host and on every
`[[remote]]` host. There is no miner timer. Build `zakurad-nu8` with
`--features internal-miner`, and authorize this host's root SSH key on each remote.

A remote runs only the fork node, with its RPC on loopback. The primary starts mining from a writable clone and verifies the seed hash. Each
remote copies the same frozen snapshot over SSH in parallel and starts mining
when its own transfer and installation finish. A failed transfer leaves the
snapshot in the generation directory and the other miners running. A
remote keeps one generation. Each node tags its coinbase with its own name, so no
two search the same work.

The first blocks come at the 450-second minimum-difficulty gap until difficulty
settles (see [Block pace](#block-pace)), so coinbase funds arrive 100 blocks after mining begins. To pay earlier,
prepare a [first-block faucet reserve](#first-block-faucet-reserve).

## Tests

`python3 -m unittest discover -s deploy/nu8-fork -p 'test_*.py'` checks the
rendered configs and units. The host commands are checked on the host.

### First-block faucet reserve

For a proof-of-work reset, prepare several ordinary transparent outputs on public
Testnet with a dedicated faucet key, one output per expected payout during warm-up.
Keep the 32-byte raw secp256k1 key in a mode-0600 file supplied by the secret
manager on the primary. Display its public address with
`pqnet-smoke --testnet --address-only --reserve-key-file PATH`. Send the outputs
in one transaction after the previous fork point. Allow at least the configured
payout plus 1,000,000 zats per output. Return change to a separate operator address
when preparing that transaction.

Add the following section to the primary's fork configuration:

```toml
[faucet_reserve]
generation = 4   # the upcoming generation
funding_txid = "<confirmed public Testnet funding transaction ID>"
key_file = "/run/secrets/nu8-faucet-key"
```

Prepare a second, public Testnet wallet transaction sweeping those outputs back
to the operator. Hold it until the new snapshot is frozen and the fork has
opened the expected seed hash, then broadcast it **on public Testnet**. The
public sweep must confirm before the first faucet payment. Preparing it ahead
of time lets that confirmation overlap the wait for NU8. The reset records the
confirmed reserve outpoints. Each payout spends one on the fork and returns
change to the dedicated key. Only the recorded outputs are selected during
warm-up. The public sweep prevents the same payout spending the reserve on
Testnet or on future forks of its state. Normal coinbase selection resumes
after maturity. A generation without a matching reserve uses the ordinary faucet.

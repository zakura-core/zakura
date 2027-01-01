# CHANGELOG

All notable changes to Zakura are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).
As a binary distribution, the `zakura` package uses
[Semantic Versioning](https://semver.org) as a baseline, with documented
release-policy exceptions for backwards-compatible additions. These exceptions
do not apply to published library crates, whose API versions are evaluated
independently.

## [Unreleased]

## [1.11.1] - 2027-01-01

### Added

- Added the `state.recovery_trees` option, which builds the post-quantum recovery trees of the Orchard and
  Ironwood pools as blocks commit. It is a prototype and off by default. A node that already has blocks adds
  up to 100 of them to each tree with every new block. It does not prune a block that a tree still needs, so the
  disk use of a pruned node grows until the trees have caught up. `zakurad prune-state` does not wait for them.
  The Orchard tree ends when recovery activates, and is only built on a network that has an activation height
  or a hardcoded tree to start from. Without the option, nothing new is stored. The database format moves
  to 35.1.0, and existing databases are reused without a resync
  ([#3112](https://github.com/zakura-core/zakura/pull/3112)).
- Added the metrics `state.finalized.orchard_recovery_tree.*` and `state.finalized.ironwood_recovery_tree.*`,
  with the values `height`, `blocks_behind` and `ready` for each tree
  ([#3112](https://github.com/zakura-core/zakura/pull/3112)).
- Added the `state.recompute_recovery_trees` option, with which an archive node computes the post-quantum
  recovery trees again from its blocks, in the background, and compares them with the values that are
  hardcoded in the release. The node logs whether they match, and does not use a value that is wrong. The
  option is off by default, and a pruned node refuses to start with it. No release has such values yet
  ([#3113](https://github.com/zakura-core/zakura/pull/3113)).
- Added the Regtest network parameter `recovery_activation_height`, the height at which post-quantum
  recovery activates. From that height, a transaction with Orchard Actions is invalid, in blocks and in the
  mempool, and block templates leave it out. The parameter is part of the post-quantum recovery prototype,
  and Mainnet and Testnet refuse it. The height must not change on an existing chain. Sapling and Ironwood
  transactions stay valid
  ([#3114](https://github.com/zakura-core/zakura/pull/3114)).
- Added state queries for recovery trees and checks for eligible roots and unspent notes.
  The checks distinguish invalid spends from cases where the node lacks a root or the chain changed
  ([#3132](https://github.com/zakura-core/zakura/pull/3132)).
- Added the `z_getrecoverytreestate` RPC. It returns the post-quantum recovery trees available
  at the end of a block. A wallet can start from the Ironwood tree before its note to build
  the path to it. The Orchard tree is returned from the end of the block before recovery activates on. For
  Sapling there is only the final root and the number of notes, if the release has them. The Orchard and
  Ironwood trees need `state.recovery_trees` ([#3133](https://github.com/zakura-core/zakura/pull/3133)).
- Added an opt-in library verifier for 2x2 and 5x5 Ironwood JoinSplit proofs
  with spending-key authorization on Regtest.
  Nodes still reject the experimental encoding during ordinary transaction admission
  ([#3138](https://github.com/zakura-core/zakura/pull/3138)).
- Regtest and private Testnets can admit Sapling withdrawals, key switches
  and Bonsai payments once both NU9 and recovery activate. Ordinary Sapling
  and Ironwood transactions then end, and miners need a transparent receiver.
  A private Testnet that sets `recovery_activation_height` and activates NU9
  must also set `allow_unshielded_coinbase_spends = true`, so that mining
  rewards stay spendable. The mempool verifies Sapling withdrawal proofs on
  transaction workers, leaving state readers available for other requests.
  On these networks, nodes restore lagging recovery trees at startup
  so the first payment can be checked without waiting for another block.
  A block that fails on a recovery payment reports why, and recovery stays
  active under network upgrades after NU9
  ([#3164](https://github.com/zakura-core/zakura/pull/3164)).
- On Regtest and private Testnets with NU9 and recovery active, Bonsai payments
  can spend and create transparent and post-quantum coins, so a wallet can pay a
  transparent address, fund a vault and shield coins. The relay fee adds the
  normal ZIP 317 price of the coins to the price of the proofs
  ([#3174](https://github.com/zakura-core/zakura/pull/3174)).

### Changed

- Ironwood transactions with opaque payloads, which are planned for NU9, now use exactly 1,600 bytes per Action
  and have no length prefix. Each such Action counts as five logical actions for fees. Recreate Regtest state
  that holds the earlier experimental encoding ([#3120](https://github.com/zakura-core/zakura/pull/3120)).
- Sped up `zakurad build-recovery-trees`, which is in builds with the `debug-commands`
  feature, and the check with `state.recompute_recovery_trees`. On an archive node, they
  now read many adjacent blocks at once and decode them on up to eight threads
  ([#3127](https://github.com/zakura-core/zakura/pull/3127)).
- When rebuilding all three recovery trees together, the offline builder skips
  large proofs and signatures in archived transactions. It checks archived
  transactions against finalized block headers even when it falls back to
  reading complete rows
  ([#3139](https://github.com/zakura-core/zakura/pull/3139)).
- Nodes now reject standalone NU9 Ironwood action payloads. This supersedes
  the 1,600-byte encoding and five-action fee rule in
  [#3120](https://github.com/zakura-core/zakura/pull/3120). Verbose transaction
  RPC responses no longer include `ironwood.actions[].opaquePayload`. Rebuild
  Regtest state if it contains transactions using any version of this prototype.
  Standard NU8 Ironwood transactions are unchanged
  ([#3150](https://github.com/zakura-core/zakura/pull/3150)).
- Updated Common to 8.0.0-alpha.9 and Hinoki to 0.5.0. The opt-in Regtest
  verifier expects Ironwood payloads after all JoinSplit pairs. Regenerate
  prototype payments and withdrawals ([#3151](https://github.com/zakura-core/zakura/pull/3151)).
- Private Testnets with their own network magic can set a recovery height.
  Nodes with NU9 and a recovery height need recovery trees and, without a
  pinned Sapling root, archive storage ([#3157](https://github.com/zakura-core/zakura/pull/3157)).
- V7 transactions now distinguish ordinary shielded bundles from recovery
  bundles. The node can decode a recovery payment but rejects it during
  admission ([#3159](https://github.com/zakura-core/zakura/pull/3159)).
- The transaction methods for ordinary Sapling, Orchard and Ironwood activity
  are now `has_standard_sapling_bundle`, `has_standard_orchard_bundle` and
  `has_standard_ironwood_bundle`. Use `uses_shielded_pool` to include recovery.
- Nodes on networks with NU9 and recovery scheduled now prepare Ironwood payment
  and Sapling and Orchard withdrawal verification keys during startup. If a key
  cannot be built, startup reports which key failed. This leaves transaction
  acceptance and activation heights unchanged
  ([#3160](https://github.com/zakura-core/zakura/pull/3160)).
- V7 recovery transactions now use Common's Sapling withdrawals to PQ
  transparent outputs, key switches and Bonsai payments. The node still
  rejects recovery transactions during admission
  ([#3163](https://github.com/zakura-core/zakura/pull/3163)).
- Use `Transaction::checked_recovery` and `Recovery::verify` in place of the
  standalone Ironwood JoinSplit decoder and verifier
  ([#3163](https://github.com/zakura-core/zakura/pull/3163)).
- Orchard key switches in V7 recovery transactions now use bundle `(3, 1)`,
  and Bonsai payments are checked against Common's replaced payment keys.
  Recovery transactions signed for the earlier identifier or keys are no
  longer valid
  ([#3166](https://github.com/zakura-core/zakura/pull/3166)).
- A Sapling withdrawal now costs 140 ZIP 317 actions, a conventional fee of
  56,000 zatoshis, in line with the other recovery transactions. It was
  priced as two actions
  ([#3166](https://github.com/zakura-core/zakura/pull/3166)).
- On Regtest and private Testnets with NU9 recovery enabled, wallets must
  generate new recovery proofs with the updated Common verifier format.
  Previously signed recovery transactions need new proofs before submission
  ([#3167](https://github.com/zakura-core/zakura/pull/3167)).
- Rust callers now use `checked_pq_shielded` and `PqShieldedOperation` for
  Sapling withdrawals, key switches and Ironwood payments. Enable
  `pq-shielded-verification` for chain verification and `pq-shielded-proof-test`
  for the optional node proof test
  ([#3171](https://github.com/zakura-core/zakura/pull/3171)).
- A private Testnet that sets `recovery_activation_height` must now also set
  an NU9 activation height. The height alone closes Orchard, and only the
  payments NU9 admits can move Orchard notes afterwards, so the node refuses
  a configuration that would leave them frozen
  ([#3175](https://github.com/zakura-core/zakura/pull/3175)).
- On Regtest and private Testnets with NU9 recovery enabled, wallets must
  regenerate Ironwood payment, key switch and Sapling withdrawal proofs.
  Sapling withdrawals still require proof of key derivation. The transparent
  balance check now uses Common and keeps the same acceptance rules
  ([#3189](https://github.com/zakura-core/zakura/pull/3189)).
- NU9 Ironwood payments and key switches now require 1,952 bytes per output.
  Wallets must rebuild and sign transactions that used 1,600-byte payloads.
  The Common update also requires new proofs for NU9 Sapling withdrawals
  ([#3195](https://github.com/zakura-core/zakura/pull/3195)).
- From NU9 activation, blocks count Ironwood JoinSplits, Orchard key switch
  proofs and Sapling withdrawals toward the shared limit of 330 shielded units.
  Each costs the larger of its input and output counts. Mainnet and Testnet
  have no NU9 activation height
  ([#3196](https://github.com/zakura-core/zakura/pull/3196)).
- NU9 Ironwood payments and key switches now require 1,690 bytes per JoinSplit
  output. Wallets must rebuild and sign transactions made with 1,952-byte
  payloads ([#3197](https://github.com/zakura-core/zakura/pull/3197)).
- NU9 payments and key switches can now spend Ironwood notes received at a
  one-time address. Nodes and wallets must upgrade together, and wallets must
  prove Ironwood payments and key switches again
  ([#3198](https://github.com/zakura-core/zakura/pull/3198)).
- Extended Mainnet support through block 3,773,636. The next block is
  expected around January 11, 2027 at 19:00 UTC. Operators should upgrade
  before then to keep their nodes running
  ([#3203](https://github.com/zakura-core/zakura/pull/3203)).
- NU9 nodes and wallets must upgrade together. Wallets need to prove pending
  Ironwood payments, key switches and Sapling withdrawals again with Hinoki 0.7
  ([#3206](https://github.com/zakura-core/zakura/pull/3206)).

### Fixed

- Fixed ephemeral state databases leaving extra temporary directories behind when checking or updating their format version ([#3121](https://github.com/zakura-core/zakura/pull/3121)).
- Concurrent Ironwood proof checks on Regtest can share a verification key without
  blocking a worker on its own request. Failed initialization can be retried
  ([#3154](https://github.com/zakura-core/zakura/pull/3154)).
- A block whose Sapling withdrawal spends a note twice, or a note that is
  already spent, is refused before the node replays the Sapling history to
  check the withdrawal's anchor
  ([#3175](https://github.com/zakura-core/zakura/pull/3175)).
- Corrected the description of network upgrades after NU9: ordinary Sapling
  and Ironwood transactions stay closed, but Sapling withdrawals, key
  switches and Bonsai payments are admitted under NU9 only. The entry for
  #3164 said recovery stays active
  ([#3175](https://github.com/zakura-core/zakura/pull/3175)).
- The transaction relay counts the memory held by signed NU9 payments, key
  switches and Sapling withdrawals. Decoding now keeps less spare space in
  script and proof buffers ([#3184](https://github.com/zakura-core/zakura/pull/3184)).
- Fixed `sendrawtransaction` taking a minute to reject a transaction with a
  transparent input that can't be spent. It now answers at once if the input is
  already spent in the best chain, and after about 5 seconds if its parent is
  unknown. In the second case the transaction stays queued, and can still be
  accepted if its parent arrives
  ([#3201](https://github.com/zakura-core/zakura/pull/3201)).
- When `sendrawtransaction` finds a missing transparent parent, the node now
  gives the submission seven seconds to enter the mempool. If admission times
  out, the node cancels that attempt before returning the error and leaves it
  out of the RPC retry queue. If the parent is in the mempool but never created
  the requested output, the node rejects the submission immediately.
  The node rechecks the chain for parents mined during the lookup. If the
  check fails, times out or exceeds the input limit, the node waits for
  mempool acceptance before scheduling any retries.
  This supersedes the five-second response in
  [#3201](https://github.com/zakura-core/zakura/pull/3201)
  ([#3202](https://github.com/zakura-core/zakura/pull/3202)).

## [1.11.0] - 2026-12-23

### Added

- Added `compact_proposals` and `compact_reuse` under `[network.zakura.bpv1]`.
  Operators can enable compact block proposals and local reconstruction
  from the core mempool independently. Both settings default to false
  ([#3050](https://github.com/zakura-core/zakura/pull/3050)).
- Starting at the configured NU9 height, version 7 Ironwood bundles may carry
  one opaque payload per action, all of the same length from 0 to 2,048 bytes.
  Mainnet and default Testnet have no scheduled NU9 height ([#3083](https://github.com/zakura-core/zakura/pull/3083)).
- Verbose transaction responses include `ironwood.actions[].opaquePayload` for
  the NU9 opaque payload variant. Empty payloads appear as empty hex strings ([#3085](https://github.com/zakura-core/zakura/pull/3085)).

### Changed

- Reduced database reads when validating blocks above the checkpoint by reusing
  the spent transparent outputs that block verification already read from the
  parent's chain ([#2199](https://github.com/zakura-core/zakura/pull/2199)).
- Transaction relay v3 keeps v2 fees and adds `HaveCredit`. Nodes advertise `txrelay3` and negotiate streams 9 and 10 with bit 18. Peers that only support v1 or v2 open no transaction relay session with v3 peers ([#2754](https://github.com/zakura-core/zakura/pull/2754)).
- Moved both BPv1 streams to version 3 on capability bit 15, even when
  both compact block settings are off. Peers that only support earlier
  versions use header sync and native block sync
  ([#3050](https://github.com/zakura-core/zakura/pull/3050)).
- `Verifier::verify`, `MempoolState::submit`, `TxRelayService::spawn` and
  `tx_relay_service_observed` now take memory accounting arguments
  ([#3071](https://github.com/zakura-core/zakura/pull/3071)).
- Regtest state from earlier builds of the NU9 opaque payload prototype must
  be recreated ([#3083](https://github.com/zakura-core/zakura/pull/3083)).
- At NU9, standard relay accepts empty or 1,120-byte Ironwood payloads. Mempool
  fees and mining templates count one extra logical action per started 500 bytes
  of payload per action ([#3084](https://github.com/zakura-core/zakura/pull/3084)).
- Extended Mainnet support through block 3,752,904, with end of support
  projected for January 5, 2027 at 19:00 UTC (11 AM Pacific). Actual timing
  depends on block production
  ([#3095](https://github.com/zakura-core/zakura/pull/3095)).
- Updated the managed zcashd sidecar from v1.4.1 to
  [v1.4.4](https://github.com/valargroup/zcashd/releases/tag/v1.4.4).
  Automatic wallet fees now default to 400 zatoshis per logical action,
  down from 1,000. The PQ consolidation discount remains off by default
  ([#3097](https://github.com/zakura-core/zakura/pull/3097)).

### Fixed

- When transaction relay stalls, Zakura ends only the relay session.
  BPv1, block sync and header sync can keep using the QUIC connection.
  Zakura waits 3 minutes before retrying relay with that peer.
  If relay stalls again less than 3 minutes after the wait ends, Zakura
  doubles the wait up to 24 minutes
  ([#2887](https://github.com/zakura-core/zakura/pull/2887)).
- Transaction relay advertises the mempool transaction size limit up to the
  wire limit. It skips larger offers and checks available memory before
  requesting a body. Transactions waiting for missing parents can hold at
  most half the mempool cost limit in relay leases.
- Transaction relay reserves memory when a transaction body arrives and
  holds it until the mempool has decided and verification has finished.
  Peers that withhold bodies or reply with `NotFound` no longer tie up
  memory. Other peers can still supply the same transaction
  ([#3071](https://github.com/zakura-core/zakura/pull/3071)).

### Security

- `tx-relay` peers can no longer make a node drop honest transaction announcements by flooding it with ids they never serve. Each session now grants its peer `Have` credit, 1,024 entries at first and more as its ids are fetched or dropped, and the sender keeps what its credit doesn't cover queued instead of losing it. This replaces the node-wide pending cap ([#2754](https://github.com/zakura-core/zakura/pull/2754)).

## [1.10.3] - 2026-12-21

### Added

- New QUIC metrics `zakura.quic.socket.send_wouldblock` and
  `zakura.quic.socket.max_burst_datagrams{family}`. `zakura_quic::ConnLoad`
  reports the packets sent and lost since the connection opened. `SendStream::set_write_ahead`
  sets a stream's write-ahead, up to `zakura_quic::MAX_WRITE_AHEAD_BYTES`
  ([#2888](https://github.com/zakura-core/zakura/pull/2888)).
- `zakura.p2p.bpv1.origin_publish_skipped{reason}` counts each solved block
  that the proposer did not publish over BPv1, and the `bpv1_stage` event
  `origin_publish_skipped` carries the reason
  ([#2891](https://github.com/zakura-core/zakura/pull/2891)).
- BPv1 `DEBUG` traces on the `bpv1_stage` target for holder pushes, pull
  grants, `WantEnd`s, late pushes and pulls, repair rounds and stripe jobs,
  and the `zakura.p2p.bpv1.driver.path_tick_seconds`,
  `zakura.p2p.bpv1.driver.queue_wait_seconds` and
  `zakura.p2p.bpv1.driver.step_duration_seconds` histograms
  ([#2892](https://github.com/zakura-core/zakura/pull/2892)).
- Under `[network.zakura.bpv1]`, `nearby_backup_pull_rtt_ms` controls which
  nearby peers can supply a stripe's last source parts. `pipeline_pulls`
  lets the node request more parts while it verifies the last one, and
  `holder_policy = "spread"` assigns one holder to each pushed part
  ([#2893](https://github.com/zakura-core/zakura/pull/2893)).
- `[network.zakura.bpv1] holder_max_loss_ppm` (default 25,000) and
  `max_degraded_holder_ppm` (default 200,000 ppm (20%)) set when a peer counts as
  degraded and how many degraded holders `spread` leaves out. A
  `seed_plan_audit` `DEBUG` trace line reports each solved block's holder
  exclusions
  ([#2893](https://github.com/zakura-core/zakura/pull/2893)).
- Added the `[memory]` section, which sizes v2 P2P from one node-wide memory
  budget. `budget = "auto"`, the default, reads the tightest of host RAM and
  the cgroup limits, `memory.high` included. On the `zakura` and `dual`
  stacks, startup logs the memory plan, and on a host below the minimum the
  chain needs it warns once and lists every term
  ([#3045](https://github.com/zakura-core/zakura/pull/3045)).
- `budget = "auto"` reads physical RAM on Windows. It refuses to start, and
  names `[memory] budget`, when a cgroup hierarchy is mounted but doesn't
  show the node's cgroup. It warns at startup when the cgroup v2 mount hides
  the parent cgroups above its root, since a parent can hold a tighter
  limit. A fixed budget warns at startup when it is above the limit the node
  detects
  ([#3045](https://github.com/zakura-core/zakura/pull/3045)).
- On Windows, `budget = "auto"` also reads the process and job memory
  limits of the job object that holds the node
  ([#3045](https://github.com/zakura-core/zakura/pull/3045)).
- Configured Testnets and Regtest can schedule NU9. It retains the NU8
  rules and peer protocol versions. Mainnet and public Testnet have no
  NU9 activation height
  ([#3057](https://github.com/zakura-core/zakura/pull/3057)).
- The v7 transaction codec reads and writes shared post-quantum input
  authorizations. The node still rejects them during verification until
  the shared spending rules are enabled
  ([#3058](https://github.com/zakura-core/zakura/pull/3058)).
- From NU9, two or more post-quantum inputs with the same lock and sequence
  can share one authorization if there are no legacy inputs. Only the first
  input carries a script. The node verifies it once and accepts the empty
  scripts of the remaining inputs for relay
  ([#3059](https://github.com/zakura-core/zakura/pull/3059)).
- Verbose transaction RPC output reports `sighashVariant` as `individual`
  or `shared` on each post-quantum input. The Rust RPC client treats an
  omitted field as `individual` and an unfamiliar name as `unknown`
  ([#3060](https://github.com/zakura-core/zakura/pull/3060)).

### Changed

- Raise the BPv1 data stream's QUIC write-ahead from 64 KiB to 256 KiB, so a
  writer of 8 MB BPv1 parts no longer waits on every part. Other streams keep
  64 KiB. QUIC connection tasks keep
  the current socket between sends instead of locking it for each transmit
  ([#2888](https://github.com/zakura-core/zakura/pull/2888)).
- The node deploy sysctls raise `net.core.optmem_max` and
  `net.core.netdev_max_backlog`, and keep `fq_codel` as the default qdisc
  ([#2888](https://github.com/zakura-core/zakura/pull/2888)).
- BPv1 receivers check the block commitment and each part proof on the
  blocking pool. Receivers look up known headers and their parents in the
  in-memory header graph. State skips eligibility scans when it loads validation
  leases
  ([#2889](https://github.com/zakura-core/zakura/pull/2889)).
- The first BPv1 repair round waits at least 250 ms, so it no longer releases
  the body claim while the block's parts wait for their proofs
  ([#2889](https://github.com/zakura-core/zakura/pull/2889)).
- BPv1 receivers parse the block straight from the decoded parts, write
  each padded payload directly into its `Arc`, and check stripes with parts
  of at least 16 KiB in up to four parallel columns. At
  8 MB, the time from a receiver's last needed part to its assembled body
  fell from 53.0 ms to 24.8 ms on an 80-node fleet
  ([#2890](https://github.com/zakura-core/zakura/pull/2890)).
- A `submitsolution` solve of a server template publishes over BPv1 once
  its parent is the best tip and its proof of work holds, before state admits
  the block. The solve must keep the template's time, and the network
  must check proof of work. A commit that fails after that publish retires
  the block ([#2891](https://github.com/zakura-core/zakura/pull/2891)).
- The BPv1 proposer keeps 16 prepared encodings instead of 4 and remembers
  its last 1,024 issued commitments. A solve of an evicted template encodes
  its body again and publishes
  ([#2891](https://github.com/zakura-core/zakura/pull/2891)).
- BPv1 queues a pushed part with its flagged `Have` as one item, so
  cancelling the push also drops the flag. A holder push turns late no sooner
  than twice the holder's RTT plus 150 ms, and a pull no sooner than one RTT
  plus 50 ms. The data stream queues 16 frames instead of 2
  ([#2892](https://github.com/zakura-core/zakura/pull/2892)).
- The BPv1 driver handles proposer seeds, part inserts and stripe results
  ahead of queued `Have`s, drains its inputs in batches, observes every
  peer's path once per tick, and runs stripe decodes ahead of queued checks.
  A `Want` reply overtakes a queued holder push. On an 80-node fleet at
  8 MB, proof-to-insert p95 fell from 7.3 ms to 1.6 ms
  ([#2892](https://github.com/zakura-core/zakura/pull/2892)).
- Each BPv1 stripe now runs its own repair clock and backoff, so one slow
  stripe no longer starts or delays repair for the block's other stripes
  ([#2893](https://github.com/zakura-core/zakura/pull/2893)).
- BPv1 pull planning ranks peers by their QUIC path loss and recent late
  pulls or pushes. A peer whose loss exceeds the median peer loss by
  `holder_max_loss_ppm`, or that turned three pull or push deadlines late,
  ranks after healthy peers whose estimated arrival falls in the same 2 ms
  step. Each late deadline counts once, however many parts it covers, and
  misses halve every 90 s. Equal suppliers tie-break in
  each node's own random order, and the planner asks no second peer for a
  part whose copy waits for its proof
  ([#2893](https://github.com/zakura-core/zakura/pull/2893)).
- A solved block whose body fits one BPv1 part, at most 4 KiB, now goes from
  the proposer to every neighbour in one hop. Before, only its holders got it
  from the proposer, and other neighbours waited for a holder's push
  ([#2893](https://github.com/zakura-core/zakura/pull/2893)).
- BPv1 now spreads pushes across holders, requests missing source parts
  from peers within 25 ms RTT, overlaps pull requests with proof checks and
  runs up to four stripe decodes or checks at once. To keep the previous
  behaviour, set `holder_policy = "legacy"`, `nearby_backup_pull_rtt_ms = 0`,
  `pipeline_pulls = false` and `decode_concurrency = 2` under
  `[network.zakura.bpv1]`
  ([#2894](https://github.com/zakura-core/zakura/pull/2894)).
- The BPv1 proposer spends less time planning seeds before it sends
  `HeaderMeta`. In a workstation benchmark with 79 peers, the `spread`
  planner took 0.62 ms for a 32 MB block, down from 20.09 ms
  ([#3033](https://github.com/zakura-core/zakura/pull/3033)).
- A BPv1 proposer now queues each holder's source parts before its parity
  parts. The session still sends relay seeds before other seeds
  ([#3033](https://github.com/zakura-core/zakura/pull/3033)).
- `tx-relay` moves to stream version 2 on capability bit 14, and each `Have`
  now carries the announced transaction's fee alongside its size, so peers
  can rank transactions by fee rate before fetching them. Version 1 on bit
  11 is retired, so a node on version 1 and a node on version 2 open no
  `tx-relay` session and relay no transactions to each other over P2P v2
  ([#3038](https://github.com/zakura-core/zakura/pull/3038)).
- The node detects host and cgroup limits when sizing its memory budget
  ([#3044](https://github.com/zakura-core/zakura/pull/3044)).
- The `zcashd-compat` preflight memory check now counts `memory.max` on every
  parent cgroup, not just the process's own cgroup and the root. It still
  ignores `memory.high`. It warns when no cgroup mount shows the process's
  memory cgroup, or when the cgroup v2 mount hides the parent cgroups above
  its root
  ([#3044](https://github.com/zakura-core/zakura/pull/3044)).
- An idle or still-handshaking v2 peer no longer holds worst-case QUIC
  windows. A new connection keeps its pending-handshake slot until the
  memory budget funds its session or refuses it. Memory now decides the
  connection count: `max_connections` is optional and is 256 when unset. On
  the v2 stack, the default `[state] read_result_byte_limit` follows read
  concurrency instead of the peer count. In `dual` mode, legacy peers' reads
  hold at most the limit less the other readers' terms, 384 MB by default,
  so legacy peers can't take the capacity that RPC reads need
  ([#3045](https://github.com/zakura-core/zakura/pull/3045)).
- `[network.zakura.bpv1] max_sessions` is unset by default, so every
  admitted connection can run a BPv1 session, and the memory budget funds
  each session's base. A set value caps the sessions and warns at startup
  if its worst case can exceed the budget
  ([#3045](https://github.com/zakura-core/zakura/pull/3045)).
- On the v2 stack, a set `node_serve_output_bytes` in
  `[network.zakura.block_sync]` or `[network.zakura.header_sync]` caps all
  serving memory in the `[memory]` plan, and a set
  `[network.zakura.block_sync] max_inflight_block_bytes` caps block sync's
  memory above the commit window. A value below the floor rises to it, and
  startup warns. Serving's floor holds two of its largest responses. At
  that floor one peer holds at most one, so a peer that stops reading
  can't stall serving to the others
  ([#3045](https://github.com/zakura-core/zakura/pull/3045)).
- BPv1 reserves memory for parts, encodings and assembled blocks until
  verification finishes
  ([#3046](https://github.com/zakura-core/zakura/pull/3046)).
- Block sync reserves memory for the next checkpoint range and limits
  requests beyond it
  ([#3047](https://github.com/zakura-core/zakura/pull/3047)).
- For a custom checkpoint list, the node reserves space for a maximum-size
  block at every height in the widest range. This prevents sync from
  stalling when the range outgrows the default reserve. If the reserve
  exceeds the memory budget, the startup warning names the list
  ([#3047](https://github.com/zakura-core/zakura/pull/3047)).
- Library users constructing `ConfiguredActivationHeights` must account for
  the new `nu9` field. Exhaustive matches on `NetworkUpgrade` must handle
  `Nu9`
  ([#3057](https://github.com/zakura-core/zakura/pull/3057)).
- Callers constructing `V7Fields` must set `pq_sighash_variant`. Use
  `Individual` for ordinary transactions and those without post-quantum inputs
  ([#3058](https://github.com/zakura-core/zakura/pull/3058)).
- ZIP 317 counts the first shared input at 800 bytes per action and the
  remaining inputs at 160 bytes per action. The consolidation discount
  then applies to both. Ten single-key shared inputs with one transparent
  output count as seven input actions after the discount
  ([#3059](https://github.com/zakura-core/zakura/pull/3059)).
- Exhaustive matches on `TransactionError` must handle
  `V7SharedPqAuthorizationNotActive` and `V7SharedPqAuthorization`.
  `pq_sigop_count` and `are_pq_inputs_standard` inspect only the first
  shared script. For an unknown variant they return the maximum count
  and an error respectively, and verification rejects the transaction
  ([#3059](https://github.com/zakura-core/zakura/pull/3059)).
- Lowered relay and mining fees when at least two post-quantum (PQ)
  inputs are spent and the transaction creates fewer transparent outputs
  than PQ inputs. Shielding a batch of rewards halves the chargeable PQ
  input bytes. Each new transparent output offsets one removal. Legacy
  inputs and shielded actions keep their usual rates
  ([#3068](https://github.com/zakura-core/zakura/pull/3068)).

### Deprecated

- `[network.zakura] peer_memory_budget_bytes` is ignored, and `[memory]
  budget` replaces it. Configs that set it still load, and startup warns
  ([#3045](https://github.com/zakura-core/zakura/pull/3045)).

### Fixed

- A segmented QUIC send that fell back to single datagrams after `EIO` and
  then hit a full socket buffer dropped its unsent datagrams, which QUIC then
  retransmitted as loss. The connection now keeps and resends them
  ([#2888](https://github.com/zakura-core/zakura/pull/2888)).
- QUIC no longer grants a peer receive credit twice when a connection's
  receive window grows back before the peer spends the credit a shrink took
  back ([#3043](https://github.com/zakura-core/zakura/pull/3043)).
- Fixed a busy-spin in the native block-sync driver when the apply lifecycle
  enters `ApplyPhase::Failed`, so the driver drains and shuts down cleanly
  instead of spinning on `wait_for_zakura_ownership`
  ([#3061](https://github.com/zakura-core/zakura/pull/3061)).
- Prevented `InboundBudget::charge_committed` from wrapping `u64` usage on
  overflow (avoiding unsolicited admission and accounting leaks after
  `InboundCharge::merge`), and made `budgeted_quic_bytes` saturate cleanly in
  `u128` on extreme inputs
  ([#3061](https://github.com/zakura-core/zakura/pull/3061)).

## [1.10.2] - 2026-12-17

### Added

- Added the consensus rule from the draft ZIP "Emergency Freeze of Shielded
  Pools". No freeze height is set yet, so it changes nothing until a release
  builds one in or an operator configures one. `ShieldedPool` moved from
  `zakura-mempool` to `zakura-chain`, which `zakura-mempool` re-exports
  ([#3024](https://github.com/zakura-core/zakura/pull/3024)).
- Added `consensus.shielded_pool_freeze_heights`, which adopts an announced
  shielded pool freeze height before a release builds it in. At startup,
  Zakura checks its stored blocks against the freeze heights. Block templates
  follow them, and `getblockchaininfo` reports them in `shieldedPoolFreezes`.
  See `docs/shielded-pool-freeze.md`
  ([#3025](https://github.com/zakura-core/zakura/pull/3025)).

## [1.10.1] - 2026-12-15

### Changed

- Offloaded post-quantum (PQ) unlock script scanning, revealed-body BLAKE2b-256
  hashing, signature-operation accounting, sighash preparation, and block
  authorizing-data digest hashing onto Rayon so large V7 PQ transactions and
  blocks no longer block Tokio async worker threads
  ([#3003](https://github.com/zakura-core/zakura/pull/3003)).
- Updated the node to use stable releases of Common 7.0.0, Zcash Script 0.0.4
  and Bonsai 0.4.0 for PQ transparent signature verification
  ([#3018](https://github.com/zakura-core/zakura/pull/3018)).
- Updated the managed zcashd sidecar to [v1.4.1](https://github.com/valargroup/zcashd/releases/tag/v1.4.1). Settling a PQ transparent payment no longer requires unlocking the wallet to derive another key ([#3019](https://github.com/zakura-core/zakura/pull/3019)).

## [1.10.0] - 2026-12-14

### Added

- `mining.miner_address` accepts a Unified Address with a post-quantum (Bonsai)
  receiver. From NU8, `getblocktemplate` and the internal miner pay the miner
  reward to it as a post-quantum output of the v7 coinbase. An address that
  also has an Orchard receiver is still paid through Ironwood, unless
  `mempool.reject_shielded_pools` lists Ironwood. Before NU8, an address that
  can only be paid through its post-quantum receiver fails to build a template
  ([#3000](https://github.com/zakura-core/zakura/pull/3000)).

### Changed

- Mempool and mining policy now count one action per 800 post-quantum input bytes or 160 legacy transparent input bytes. A single-key Bonsai spend with one standard output now requires 4,000 zatoshis instead of 20,000
  ([#3002](https://github.com/zakura-core/zakura/pull/3002)).
- NU8 activates on Mainnet at height 3,685,000, expected around 03:15 UTC on December 17, 2026. Nodes now advertise protocol version 170210, ZIP 204's NU8 Mainnet version ([#3008](https://github.com/zakura-core/zakura/pull/3008)).
- Mainnet support ends after block 3,728,739, projected for December 29 at 19:00 UTC (11 AM Pacific). Actual timing depends on block production ([#3008](https://github.com/zakura-core/zakura/pull/3008)).
- Updated Common to 7.0.0-rc.1, which schedules NU8 on Mainnet and uses Bonsai 0.4.0-rc.3 for post-quantum transparent signatures ([#3008](https://github.com/zakura-core/zakura/pull/3008)).
- Updated the managed zcashd sidecar to [v1.4.0](https://github.com/valargroup/zcashd/releases/tag/v1.4.0) for NU8. Operators running a separate sidecar must upgrade it alongside Zakura before activation ([#3013](https://github.com/zakura-core/zakura/pull/3013)).

### Fixed

- `getblocksubsidy` always includes `fundingstreams`, as an empty list when no
  direct funding stream is active, which is the case from NU8 on Mainnet. Some
  pool software, such as S-NOMP, reads the field unconditionally and would
  otherwise stop at activation
  ([#3012](https://github.com/zakura-core/zakura/pull/3012)).
- The `zakura-rpc` client parses `getblocksubsidy` replies without
  `fundingstreams`, and `getblock` and `getblockheader` replies without
  `nextblockhash`, as at the chain tip
  ([#3012](https://github.com/zakura-core/zakura/pull/3012)).

## [1.9.3] - 2026-12-10

### Changed

- Mempool and mining fee policy count one logical action per 160 aggregate transparent input bytes across all transaction versions, including each v7 legacy input's sighash record
  ([#2994](https://github.com/zakura-core/zakura/pull/2994)).
- Change the authorization commitment for v7 transactions that spend transparent inputs, including post-quantum inputs. Nodes using the previous rule calculate a different block authorization root for blocks that contain these spends ([#2990](https://github.com/zakura-core/zakura/pull/2990)).

### Fixed

- `getblocksubsidy` now returns NU6-era funding stream labels and ZIP 1015 specification URLs for all upgrades from NU6 onwards (instead of falling back to pre-NU6 metadata on NU6.1 and later) and orders `lockboxstreams` by ZIP 248 lockbox ID
  ([#2989](https://github.com/zakura-core/zakura/pull/2989)).
- Rejected corrupted negative trailing FDLDF changes in non-finalized backup files and truncated intermediate legacy `BlockInfo` rows on disk instead of silently decoding them as older formats
  ([#2989](https://github.com/zakura-core/zakura/pull/2989)).

## [1.9.2] - 2026-12-10

### Added

- Added the NU7.1 network upgrade ahead of the NU7.1 coinholder poll. It has
  no Mainnet or Testnet activation height and keeps the NU7 rules for now.
  Configured Testnets and Regtest accept an `NU7.1` activation height
  ([#2774](https://github.com/zakura-core/zakura/pull/2774)).
- Added ZIP 248 v7 transaction validation from NU7.1, including v7 coinbase
  transactions that state their block's height, subsidy, and lockbox deposit.
  NU7.1 has no Mainnet or Testnet activation height and release builds still
  reject NU7.1 blocks, so this only applies to test builds on Regtest or
  configured Testnets that set an NU7.1 height
  ([#2813](https://github.com/zakura-core/zakura/pull/2813)).
- Added v7 coinbase transactions to `getblocktemplate` from NU7.1, falling
  back to the earlier coinbase format at a ZIP 271 lockbox disbursement
  height. Like NU7.1 validation, this only applies to test builds on Regtest
  or configured Testnets that set an NU7.1 height
  ([#2814](https://github.com/zakura-core/zakura/pull/2814)).
- Added the `valuePoolDeltas` and `coinbase` fields to verbose
  `getrawtransaction` and `getblock` transaction output for v7 transactions,
  which only those test networks contain. A v7 coinbase transaction has no
  coinbase input, so its verbose `vin` is empty, and pool and explorer
  software that detects a coinbase by `vin[0].coinbase` misclassifies it.
  Detect a v7 coinbase by its `coinbase` object instead, which states the
  block height in `blockHeight`, the issuance in `blockSubsidy` and
  `lockboxValue`, and the miner's data in `coinbaseData` and, when the miner
  answers a poll, `minerPoll`, which is omitted otherwise
  ([#2814](https://github.com/zakura-core/zakura/pull/2814)).
- From NU8, ZCG's 8% funding stream ends and the same share goes to the new
  Future Dev and Legal Defense Fund Lockbox until the stream's scheduled end,
  as ZIP 1018 specifies. v7 coinbases state it as a deposit into lockbox 1
  (`FDLDF_POOL`), and `getblocksubsidy` lists it as a lockbox stream.
  Mainnet has no NU8 height yet, and Testnet's NU8 height comes after the
  stream ends, so neither network changes. Configured Testnets must use explicit
  height ranges if the redirect would restart another recipient’s address list
  or overwrite a configured FDLDF share
  ([#2835](https://github.com/zakura-core/zakura/pull/2835)).
- From NU8, the Future Dev and Legal Defense Fund Lockbox's share goes into
  its own chain value pool, which counts toward the chain supply instead of
  the NSM balance. `getblockchaininfo` and `getblock` list it as the `fdldf`
  value pool, and the `state.finalized.value_pool.fdldf` metric reports it.
  `zakura-rpc` clients from earlier versions reject the seventh value pool, so
  upgrade them along with the node. The state database moves to format 35,
  which reuses the existing cache, and older Zakura versions can't open it
  ([#2837](https://github.com/zakura-core/zakura/pull/2837)).
- Added the experimental `[network.zakura.bpv1] proposer_source_first_push`
  setting, off by default. A proposer with it on has its BPv1 holders push
  only source parts, so receivers can assemble without a Reed–Solomon decode
  and holders upload less, at the cost of the default tolerance for
  withholding holders. A `zakura.p2p.bpv1.stripe.jobs` counter now reports
  stripe jobs by kind
  ([#2857](https://github.com/zakura-core/zakura/pull/2857)).
- The optional `[network.zakura.quic] unsent_low_watermark_bytes` limits the
  stream data a QUIC connection holds unsent to about that many bytes beyond
  its congestion window. Unset keeps today's static send window
  ([#2859](https://github.com/zakura-core/zakura/pull/2859)).
- Added the `[mempool] reject_shielded_pools` setting and the `zakurad start --reject-shielded-pool` flag. They take `sapling`, `orchard` or `ironwood`, and the node then doesn't accept, relay or mine transactions with a bundle in a listed pool. It still accepts blocks that contain them. With `ironwood` listed, coinbases the node builds pay the miner address's transparent receiver ([#2876](https://github.com/zakura-core/zakura/pull/2876)).
- The node decodes v7 transparent bundles with post-quantum inputs and outputs and computes their transaction and signing digests. The verifier rejects transactions with these entries pending activation support ([#2914](https://github.com/zakura-core/zakura/pull/2914)).
- `z_listunifiedreceivers` and `z_validateaddress` accept Revision 2 unified addresses. `z_listunifiedreceivers` refuses a Revision 2 address that carries an expiry height or expiry time ([#2914](https://github.com/zakura-core/zakura/pull/2914)).
- The state database indexes Bonsai balances, unspent outputs and transaction IDs by PQ lock ([#2915](https://github.com/zakura-core/zakura/pull/2915)).
- Wallets can query balances, transaction IDs and unspent outputs by Revision 2 PQ address alongside legacy transparent addresses ([#2916](https://github.com/zakura-core/zakura/pull/2916)).
- Operators can use `pqnet-smoke` to fund and spend a Bonsai coin and check balances, unspent outputs and transaction history on Regtest. It authenticates with `--rpc-cookie` or `--rpc-user`/`--rpc-password`, and pays each transaction's ZIP 317 conventional fee unless `--fee` overrides it ([#2917](https://github.com/zakura-core/zakura/pull/2917)).
- The state stores post-quantum coins alongside legacy transparent UTXOs in database format 33. ([#2918](https://github.com/zakura-core/zakura/pull/2918)).
- Regtest operators can enable post-quantum transparent block validation at a configured height. ([#2919](https://github.com/zakura-core/zakura/pull/2919)).
- Both mempools relay activated post-quantum spends on Regtest, including standard threshold spends with up to 15 signature checks. ([#2920](https://github.com/zakura-core/zakura/pull/2920)).
- Private pqnet release builds can select the draft NU8 branch ID with the `nu8-private` feature. CI checks that a normal release build leaves the feature off. An operator who deliberately builds with it must never run that build on Mainnet or public Testnet: it advertises the NU8 protocol version (170_210) on every network and parses draft-branch-ID v7 transactions. ([#2922](https://github.com/zakura-core/zakura/pull/2922)).
- Added the ZIP 219 consensus rules from NU8. Blocks and the mempool reject
  any transaction whose Sapling value balance is negative, which would add
  value to the Sapling pool, and any coinbase transaction with Sapling
  outputs, even zero-valued ones. Sapling-to-Sapling transfers and
  withdrawals from Sapling stay valid. Release builds still reject NU8
  blocks, so this only affects test builds on networks that set an NU8
  height ([#2924](https://github.com/zakura-core/zakura/pull/2924)).
- Added ZIP 233 from NU8. A v7 transaction can remove value from circulation
  with a nonpositive NSM value pool delta, and a positive one is rejected. A
  coinbase transaction's removal counts toward its total output value, and
  removed value comes off the issued supply and is added to the ZIP 234 NSM
  value balance. Release builds apply these rules on public Testnet from NU8 at
  height 4,726,000. Mainnet has no NU8 height yet
  ([#2928](https://github.com/zakura-core/zakura/pull/2928)).
- `pqnet-smoke --to ADDRESS` funds a Regtest PQ or transparent address from an anyone-can-spend coinbase output and sends the transaction without mining it. `--outpoint TXID:INDEX` selects the output, so concurrent wallet test runs can each claim their own coin ([#2932](https://github.com/zakura-core/zakura/pull/2932)).
- `pqnet-smoke --case NAME` builds the transactions for one PQ transparent chain property, such as a corrupted signature, a multisig with an empty slot or an input script at the standardness limit, and prints them without sending them. `--case list` names every case, and `--to` takes `--count N` to pay an address several coins at once ([#2936](https://github.com/zakura-core/zakura/pull/2936)).
- A configured Testnet with its own `network_magic` can set
  `allow_unshielded_coinbase_spends = true` to spend coinbase outputs to transparent and
  PQ outputs, as Regtest does. Public Testnet's magic refuses it
  ([#2948](https://github.com/zakura-core/zakura/pull/2948)).
- `pqnet-smoke --profile high-volume` signs the ordinary smoke run with an unpruned, high-volume Bonsai key. The default stays the regular key that wallets use. `--address-only` now derives the ordinary run's funding address offline ([#2970](https://github.com/zakura-core/zakura/pull/2970)).

### Changed

- Bump `zakura-network` to 20.0.0 for the new `LegacyGossipError::ResponseFrameBudget` variant. Consumers with exhaustive `LegacyGossipError` matches must handle it ([#1564](https://github.com/zakura-core/zakura/pull/1564)).
- Start the node's other services while legacy startup connections finish. A
  Mainnet restart now reaches RPC and the chain tip about 6 s sooner
  ([#2332](https://github.com/zakura-core/zakura/pull/2332)).
- `getaddressutxos` does less work for addresses with many recent transactions. The node
  now reads the transaction ID of each returned UTXO directly, instead of first collecting
  every transaction ID of the requested addresses in the non-finalized chain
  ([#2583](https://github.com/zakura-core/zakura/pull/2583)).
- A v2 node now uses its Zakura bootstrap peers only to find its first peers. Only the bootstrap dialer dials them, at most two at a time, while the node has outbound peers on fewer than two other hosts. After a failed dial to a bootstrap peer's configured address, the next dial tries the addresses the peer's signed record advertises, so a bootstrap peer that moved stays reachable. Once outbound peers on four other hosts have stayed connected for a minute, it closes the connections it opened to them. A node whose connection cap leaves few slots for its own dials waits for fewer hosts, but at least two. A connection a bootstrap peer opened, a pinned peer's, or a legacy-to-v2 upgrade's stays. The bootstrap peers' inbound slots no longer fill once the v2 network outgrows them. A node whose own ID is among its bootstrap peers, such as a default seed or a node in a fleet that lists all its nodes, still keeps every other bootstrap peer connected, so those nodes stay a full mesh. Any other node that finds no other peers keeps two bootstrap peers connected instead of all. A private fleet whose nodes list only each other can therefore split, so give every node the same list, itself included ([#2786](https://github.com/zakura-core/zakura/pull/2786)).
- A v2 node now has a discovery dial target of 23 ordinary outbound
  connections, bootstrap peers included. Discovery stops starting ordinary
  dials once the node has 23, instead of dialing until it holds 83 of the
  Mainnet default of 92 connections. Bootstrap dials and, on the Dual stack,
  legacy upgrade dials don't check the target, so a seed redialing the other
  seeds, or a Dual-stack node upgrading legacy peers, can still go above 23
  within the 92. The node still accepts up to 69 inbound connections within
  the same 92 total. Reachable nodes used to dial each other up to 83 and
  leave about 9 slots each for nodes whose discovery record carries no
  address, such as one on the default wildcard listener without
  `network.external_addr`, which can only dial. Now most of their 69 inbound
  slots stay free for those nodes. In a network of about 25 to 83 reachable
  nodes with few dial-only nodes, a reachable node can end up with fewer peers
  than before ([#2806](https://github.com/zakura-core/zakura/pull/2806)).
- BPv1 now sends `HeaderMeta` on the data stream, ahead of the block's parts and `Have`s. A peer that sends a block's parts or `Have`s before its `HeaderMeta` crossed the connection is now disconnected. BPv1 moves to stream version 2 under capability bit 13 and retires bit 12, so a node on this release runs no BPv1 session with a `v1.9.0` BPv1 peer but keeps the connection ([#2810](https://github.com/zakura-core/zakura/pull/2810)).
- Updated Common to 6.0.0-rc.1, including faster proof verification
  ([#2819](https://github.com/zakura-core/zakura/pull/2819)).
- BPv1 block propagation now runs by default on the `zakura` and `dual` P2P stacks. Testnet and Regtest default to `dual`, so a default node there now runs BPv1. A mining node running BPv1 adds BPv1's commitment, a null-data output, to the `getblocktemplate` coinbase. The default `[network.zakura.bpv1] max_sessions` rises from 64 to 102, so every admitted connection gets a BPv1 session. Set `[network.zakura.bpv1] enabled = false` to turn BPv1 off. A `legacy` node still runs without it ([#2826](https://github.com/zakura-core/zakura/pull/2826)).
- The default `[network.zakura] peer_memory_budget_bytes` rises from 17 GiB to 18 GiB, so it funds BPv1's receive shares on 92 ordinary peers and ten preferred gateways. A config that sets 17 GiB explicitly, as `zakurad generate` wrote in v1.9.0, funds 101 connections on Mainnet with BPv1 on. A config that sets the budget near the old minimum of 17 connections may now fund fewer and refuse to load; raise the budget or turn BPv1 off ([#2826](https://github.com/zakura-core/zakura/pull/2826)).
- A `zakura`-only stack refuses `[mempool] implementation = "classic"` at startup, because the classic pool has no transaction relay on v2. Use the default pool core, or `dual` with the classic pool ([#2828](https://github.com/zakura-core/zakura/pull/2828)).
- The classic pool exchanges transactions only with legacy TCP peers. A `dual` node with the classic pool exchanges none with its P2P v2 peers, and warns at startup. A `zakura` node with `[network.zakura.tx_relay] enabled = false` relays no transactions, and also warns ([#2828](https://github.com/zakura-core/zakura/pull/2828)).
- On a `zakura`-only node, legacy peer requests fail at once instead of waiting for a legacy peer that never connects, and the node runs no legacy block gossip task. `mempool.gossiped.transactions.total` now counts only advertisements that reached peers ([#2828](https://github.com/zakura-core/zakura/pull/2828)).
- A default discovery record lists two fewer services, so it shrinks from 361 B to 309 B ([#2828](https://github.com/zakura-core/zakura/pull/2828)).
- The default `[network.zakura] peer_memory_budget_bytes` falls from 18 GiB to 16 GiB, because a connection no longer funds the two legacy streams' receive shares. It still funds 92 ordinary peers and ten preferred gateways ([#2828](https://github.com/zakura-core/zakura/pull/2828)).
- Defaulted `[network.zakura.quic] initial_window_bytes` to 512 KiB (`524,288`
  bytes) instead of `quinn-proto`'s ~12 KiB controller default so short BPv1
  part bursts on fresh QUIC connections are not stalled by CUBIC's
  application-limited congestion-window ceiling. Operators can still override
  `initial_window_bytes` in `zakura.toml`
  ([#2830](https://github.com/zakura-core/zakura/pull/2830)).
- Reduced CPU and scheduling overhead on BPv1 block-propagation hot paths:
  compact `submitsolution` solves from server templates now reuse the template's
  serialized transaction bytes when publishing to BPv1, stripe decode and
  re-encode checks reuse verified part leaf digests, full block assembly runs on
  blocking worker threads instead of async reactors, session broadcasts wake
  buffered early-part peers first on admission and highest-RTT peers first on
  holder pushes, and exact-header admission avoids a duplicate parent
  validation-lease lookup
  ([#2832](https://github.com/zakura-core/zakura/pull/2832)).
- Each v2 connection's memory cost rises by 30,740 bytes, to 155,803,351 bytes at the defaults, for the larger `Status` allowance. The default `[network.zakura] peer_memory_budget_bytes` of 18 GiB still funds 108 connections on Mainnet. A budget set just above the minimum connection count may now fund one connection fewer, and it refuses to load if that drops it below the minimum; raise it slightly ([#2834](https://github.com/zakura-core/zakura/pull/2834)).
- Replaced `quinn-proto`'s CUBIC with an RFC 9438 controller whose
  congestion-avoidance epoch skips idle time. The first block burst after an
  idle gap no longer doubles the congestion window every round trip and loses
  packets. The new optional `[network.zakura.quic] min_window_bytes` limits how far
  a non-persistent loss can reduce the window
  ([#2843](https://github.com/zakura-core/zakura/pull/2843)).
- BPv1 and header sync now send ahead of block sync, discovery, legacy gossip
  and tx relay on a shared QUIC connection. BPv1 control outranks BPv1 data.
  The priority is local and never on the wire
  ([#2845](https://github.com/zakura-core/zakura/pull/2845)).
- With BPv1, a node now batches the `Have`s it sends a block's proposer like
  its other announcements, up to 32 indices or 2 ms, instead of one frame per
  verified part
  ([#2847](https://github.com/zakura-core/zakura/pull/2847)).
- Stopped v2 transaction relay from announcing every pooled transaction to
  every peer again after a reorg resets the mempool. Peers already told about a
  transaction, or that announced it, are not told again, which removes the
  repeated body fetches that followed each reorg
  ([#2848](https://github.com/zakura-core/zakura/pull/2848)).
- Reduced the time from state admission to BPv1 publish for a solved block:
  the proposer now records the coinbase Merkle paths and body identity when it
  builds a mining template, and reuses them for `submitsolution`,
  `submitblock` and trusted submissions instead of hashing every transaction
  again. Blocks that miss the recorded paths hash each transaction once
  instead of twice
  ([#2849](https://github.com/zakura-core/zakura/pull/2849)).
- Reduced block-sync task wakeups: a peer's `Status` no longer wakes every
  block-sync peer routine, only those that deferred floor work to a faster
  peer. This removes millions of spurious wakeups per run on large networks
  ([#2851](https://github.com/zakura-core/zakura/pull/2851)).
- With BPv1, a proposer now sends each neighbour its seeds from every stripe
  in turn instead of one whole stripe after another, so a multi-stripe block's
  last stripe no longer waits behind the first
  ([#2852](https://github.com/zakura-core/zakura/pull/2852)).
- Moved block-sync decoding of bodies of 64 KiB or more, and their Merkle-root
  check, from async workers to the blocking pool, so a large block no longer
  stalls QUIC I/O on the worker that receives it. Exact-header admission now
  logs each stage's wall time under the `bpv1_stage` target
  ([#2853](https://github.com/zakura-core/zakura/pull/2853)).
- A QUIC receiver no longer sends a MAX_DATA packet for every frame it
  handles. Receive-window grows smaller than an eighth of the window wait up
  to 10 ms for more, unless the peer's credit is down to half the window
  ([#2854](https://github.com/zakura-core/zakura/pull/2854)).
- On Linux, the QUIC endpoint receives up to 32 datagrams per `recvmmsg`
  system call instead of one per `recvmsg`, and routes up to 64 per wakeup.
  This cuts receive system calls when many peers send at once
  ([#2856](https://github.com/zakura-core/zakura/pull/2856)).
- QUIC stream reads now take up to 64 KiB from the connection per request,
  up from 4 KiB, so a run of small frames costs one request
  ([#2858](https://github.com/zakura-core/zakura/pull/2858)).
- QUIC writers blocked on a connection's send window resume highest stream
  priority first, and the BPv1 data stream's outbound transport queue holds
  two frames instead of 128, so queued block parts stay cancellable
  ([#2859](https://github.com/zakura-core/zakura/pull/2859)).
- A node with an empty state now commits the bundled genesis block at startup on
  Mainnet and Testnet, as it already did on Regtest, instead of downloading genesis
  from a peer ([#2861](https://github.com/zakura-core/zakura/pull/2861)).
- Replaced `lockboxValue` and `lockboxValueZat` in the verbose v7 `coinbase`
  object with `lockboxDeposits`, a list of `{lockboxId, value, valueZat}`
  entries in ascending order of `lockboxId`, following the latest ZIP 248
  revision. A lockbox with no deposit in the block has no entry. Like the rest
  of NU8, this only applies to test builds on Regtest or configured Testnets
  that set an NU8 height
  ([#2910](https://github.com/zakura-core/zakura/pull/2910)).
- Renamed the NU7.1 network upgrade to NU8, following the NU8 deployment ZIP
  draft, and changed its consensus branch ID from the `0xfffffffe`
  placeholder to `0x42e13092`. Configured Testnets and Regtest now take an
  `NU8` activation height instead of `NU7.1`. Release builds still reject
  NU8 blocks, so this only affects test builds on networks that set an NU8
  height ([#2912](https://github.com/zakura-core/zakura/pull/2912)).
- The v7 transparent bundle encodes a PQ input count and a PQ output count. A legacy-only bundle gains two zero bytes. Every v7 transaction with a transparent bundle gets a new transaction ID. The transparent authorization digest also changes when the transaction spends a legacy or PQ transparent input. ([#2914](https://github.com/zakura-core/zakura/pull/2914)).
- `mining.miner_address` refuses a unified address that carries an expiry or that has no receiver the node can pay ([#2914](https://github.com/zakura-core/zakura/pull/2914)).
- The state database format moves to version 34. Mainnet and Testnet reuse their format 33 databases. A Regtest node doesn't reuse a format 33 database, because format 33 lacks post-quantum index rows: it logs a warning naming the old directory, leaves that directory in place and restarts its chain at genesis ([#2915](https://github.com/zakura-core/zakura/pull/2915)).
- `zakura_rpc::methods::Utxo::address()` now returns `&UtxoAddress` instead of `&transparent::Address`, and `Utxo::into_parts()` returns a `UtxoAddress` in place of the `transparent::Address`. `UtxoAddress` is either a transparent address or a PQ address. The JSON of legacy coins is unchanged ([#2916](https://github.com/zakura-core/zakura/pull/2916)).
- Post-quantum input scripts are now capped at 174,080 bytes (170 KiB), down
  from 512 KiB, matching the draft PQ transparent ZIP. PQ spends are active
  only on Regtest, so this doesn't affect Mainnet or Testnet
  ([#2930](https://github.com/zakura-core/zakura/pull/2930)).
- Post-quantum transparent inputs and outputs activate at each network's NU8
  activation height. They previously activated only on Regtest, at a separate
  height that the network identity did not include
  ([#2933](https://github.com/zakura-core/zakura/pull/2933)).
- Every v7 signature digest now commits to the post-quantum coins that the
  transaction's PQ inputs spend (S.4b, from Common #829), so legacy transparent
  and shielded signers can no longer be shown inconsistent descriptions of
  those coins. This changes every v7 signature digest; v7 is not active on
  Mainnet or Testnet
  ([#2935](https://github.com/zakura-core/zakura/pull/2935)).
- `zakura-chain`: `SigHasher::new` and `Transaction::sighasher` take the PQ
  coins that the PQ inputs spend
  ([#2935](https://github.com/zakura-core/zakura/pull/2935)).
- A transaction the mempool refuses as non-standard now names the reason, so `sendrawtransaction` reports, for example, `transaction is non-standard: transaction is dust` rather than only `transaction is non-standard` ([#2936](https://github.com/zakura-core/zakura/pull/2936)).
- The mempool now accepts transparent post-quantum multisig spends with up to 20 signature checks per input, up from 15. The legacy P2SH limit stays at 15 ([#2942](https://github.com/zakura-core/zakura/pull/2942)).
- Regtest nodes now verify PQ transparent spends with Bonsai BLAKE2 0.4.0-rc.1.
  Signatures from SHA-2 and Bonsai 0.3.0 no longer verify. Use a matching wallet and generate
  new PQ transparent receivers before funding them
  ([#2943](https://github.com/zakura-core/zakura/pull/2943)).
- NU8 v7 transactions now use the final ZIP 248 version group ID `0x8787A320` in place of the placeholder `0xFFFFFFF7`. The ID is part of every v7 txid and signature digest, so nodes reject v7 transactions and blocks built with the placeholder. Networks that already mined v7 blocks with the placeholder must be reset to before NU8 ([#2949](https://github.com/zakura-core/zakura/pull/2949)).
- The mempool accepts PQ transparent input scripts up to 163 KiB (166,912 bytes). The consensus limit remains 170 KiB ([#2955](https://github.com/zakura-core/zakura/pull/2955)).
- Scheduled NU8 on Testnet at block height 4,726,000. Testnet nodes must upgrade before that height: an older node keeps NU7 rules there and leaves the network ([#2956](https://github.com/zakura-core/zakura/pull/2956)).
- Every build now validates NU8 blocks, so the NU8 rules in this release apply to release builds too, not only to test builds ([#2956](https://github.com/zakura-core/zakura/pull/2956)).
- `zakurad` advertises network protocol version 170200, ZIP 204's NU8 Testnet version, on every network. From 4,726,000, Testnet nodes disconnect peers that advertise a lower version, such as older Zakura releases and Zebra 7 nodes, which advertise 170190 ([#2956](https://github.com/zakura-core/zakura/pull/2956)).
- A configured Testnet with no `activation_heights`, or with `inherit_activation_heights = true` and no `NU8` entry, also activates NU8 at 4,726,000. To keep a configured Testnet off NU8, list every activation height without `inherit_activation_heights`, or set its own `NU8` height ([#2956](https://github.com/zakura-core/zakura/pull/2956)).
- The mempool now accepts transactions up to 320,000 bytes by default. A wallet can combine two fully signed 20-of-20 Bonsai inputs in one transaction. [#2958](https://github.com/zakura-core/zakura/pull/2958)
- PQ transparent scripts now reject RIPEMD160, SHA1 and HASH160, restrict which operations can copy stack items, and limit the size of values that can be moved, hashed or compared ([#2959](https://github.com/zakura-core/zakura/pull/2959)).
- The mempool lets a post-quantum (PQ) transparent input spend a PQ output of another unmined transaction, as a legacy transparent input may spend a legacy one, within the same three-transaction package limit. An input still spends only a coin of its own kind, and a PQ child leaves the mempool with its parent. The mempool's `UnspentOutput` answer now carries a `transparent::CreatedOutput`, which names the output's kind ([#2965](https://github.com/zakura-core/zakura/pull/2965)).
- PQ transparent outputs now commit to their spending script with BLAKE2b-256 personalized with `ZcashIP273Script`, as ZIP 273 specifies, instead of SHA-256. Every PQ address changes, and outputs that commit with SHA-256 can no longer be spent ([#2968](https://github.com/zakura-core/zakura/pull/2968)).
- NU8 PQ transparent spends now push the raw Bonsai signature. Zakura rejects a signature with the former trailing hash type byte ([#2969](https://github.com/zakura-core/zakura/pull/2969)).
- PQ transparent spends now use Bonsai 0.4.0-rc.2 and the same signing context on every network.
  Wallets restoring keys from earlier versions need the matching Bonsai implementation.
  Generate new PQ transparent receivers with the updated wallet before funding them
  ([#2975](https://github.com/zakura-core/zakura/pull/2975)).
- `sendrawtransaction` rejects hex that holds a transaction followed by extra bytes, with the deserialization error ([#2973](https://github.com/zakura-core/zakura/pull/2973)).
- A configured Testnet no longer reuses a format 33 state database, which can lack post-quantum index rows; the node starts a fresh database and syncs from genesis ([#2973](https://github.com/zakura-core/zakura/pull/2973)).

### Removed

- Zakura nodes no longer carry legacy Zebra gossip and requests over P2P v2 streams (stream kinds 2 and 3, capability bit 0). Block propagation and transaction relay on v2 use the native paths: header sync, block sync, BPv1 and `tx-relay`. On a configured network with its own genesis hash, only legacy TCP peers serve genesis, so a `zakura`-only node, or a `dual` node with no legacy TCP peer, takes genesis through `submitblock`. A fresh v1.9.0 `zakura`-only node fetches genesis only over those legacy streams, so it needs a v1.9.0 peer to start ([#2828](https://github.com/zakura-core/zakura/pull/2828)).
- The `zakura.p2p.compat_exchange.held_bytes`, `zakura.p2p.legacy.inbound.queue_full`, `zakura.p2p.legacy.inbound.refused` and `zakura.p2p.legacy.inbound.tx_messages` metrics and the `legacy_request.jsonl` trace table are gone with the legacy streams ([#2828](https://github.com/zakura-core/zakura/pull/2828)).
- The node refuses a configuration that sets the removed
  `network.testnet_parameters.pq_activation_height`, with an error that says to
  set `activation_heights.NU8` instead
  ([#2933](https://github.com/zakura-core/zakura/pull/2933)).
- The `V7PqNotActive` transaction error. A post-quantum input or output in a
  block before NU8 fails with the v7 transparent bundle's `V7BundleNotActive`
  error, or earlier with `WrongConsensusBranchId`
  ([#2933](https://github.com/zakura-core/zakura/pull/2933)).
- Removed the `nu8-private` build feature and the `zakurad start` check that refused to run it on Mainnet or public Testnet. Every build now carries the NU8 branch ID, so builds that passed `--features nu8-private` must drop the flag ([#2956](https://github.com/zakura-core/zakura/pull/2956)).

### Fixed

- The Docker image now starts as a non-root user (for example with
  `--user 10001:10001`, `--cap-drop=ALL` or `--read-only`). The entrypoint
  changes data directory ownership only when it runs as root; otherwise each
  configured directory must already be writable by that user or its group
  ([#2741](https://github.com/zakura-core/zakura/pull/2741)).
- With BPv1 enabled, a block that native block sync commits while BPv1 is still collecting it is now retired at once, so BPv1 stops requesting its parts, frees its slot, and no longer submits a second copy for verification ([#2800](https://github.com/zakura-core/zakura/pull/2800)).
- With BPv1 enabled, native block sync no longer downloads a second copy of a near-tip block that BPv1 is about to deliver. BPv1 claims the body before headerchain sees the header, and native block sync briefly reserves a body whose header arrives first. Header sync no longer fetches a near-tip header from a BPv1 peer whose `HeaderMeta` carries it ([#2809](https://github.com/zakura-core/zakura/pull/2809)).
- A transaction download now goes to, or waits up to two seconds for, the peer whose announcement it came from, even before that announcement is recorded, instead of a random peer that does not have it. Transactions a zcashd sidecar wallet announces are no longer lost this way ([#2811](https://github.com/zakura-core/zakura/pull/2811)).

- While syncing, a transaction download can still fall back to a ready peer after two seconds even if a block request is waiting for an archive peer ([#2811](https://github.com/zakura-core/zakura/pull/2811)).

- If a legacy peer reports a transaction missing or disconnects during a download, the node can ask one other peer that announced it within the original download deadline ([#2811](https://github.com/zakura-core/zakura/pull/2811)).
- Dual-stack nodes no longer abandon a legacy block download that takes more
  than three seconds to arrive. Before, a dual node fell back to Zakura peers
  mid-transfer, and if no Zakura peer had the block, its chain stalled until the
  sync watchdog fired
  ([#2829](https://github.com/zakura-core/zakura/pull/2829)).
- A block that a `NODE_BLOCK_PUSH` peer pushes while the node is already
  downloading the same block is now verified at once, instead of dropped while
  the download finishes
  ([#2831](https://github.com/zakura-core/zakura/pull/2831)).
- A v2 node now announces its newest block to its peers within a second, however fast blocks arrive. Blocks less than a second apart share one announcement. Block sync held a new tip's `Status` back once a token bucket that refilled every 15 s ran low, so when blocks came faster than that for a few minutes, v2 peers got them up to 15 s late. Block-sync `Status` now follows header sync's cadence: at most one a second, with range corrections still 30 s apart. A node on an older version still accepts every announcement, but it logs a `cadence.exhausted` trace and counts it in `zakura.p2p.cadence.exhausted` whenever a peer announces tips faster than one per 15 s, for example while that peer catches up ([#2834](https://github.com/zakura-core/zakura/pull/2834)).
- Fixed v2 header sync holding each new tip for up to 5 s when blocks arrive
  faster than one every 5 s. A peer that reopens its header subscription a
  few headers behind each new tip now gets its `Open` walk token back when
  the first page reaches the target within 16 headers, the selected tip is
  at most 16 headers past the target, and the subscription asks for no
  auxiliary records, so it no longer drains the connection's walk meter
  ([#2836](https://github.com/zakura-core/zakura/pull/2836)).
- An RPC secondary started with `zakura_rpc::sync::init_read_state_with_syncer` now adds the lockbox funding stream of each non-finalized block to its chain value pools, so `getblockchaininfo` and `getblock` report the same `valuePools`, `chainSupply` and `nsmValueBalance` as the primary ([#2841](https://github.com/zakura-core/zakura/pull/2841)).
- A peer that serves a gossiped block with a rewritten coinbase height, or with
  authorizing data the node can't yet check against the header, no longer
  makes the node drop an honest second copy of the same block
  ([#2842](https://github.com/zakura-core/zakura/pull/2842)).
- BPv1 now pauses reading a peer's data stream while the per-peer early record
  lacks room for one more part during local header admission. If admission
  needs a missing parent, the receiver keeps reading so its header can arrive
  ([#2844](https://github.com/zakura-core/zakura/pull/2844)).
- Enabled TCP_NODELAY for indexer gRPC connections to avoid Nagle delays on small
  writes ([#2846](https://github.com/zakura-core/zakura/pull/2846)).
- With BPv1, a node no longer asks one peer for more parts than its pull
  window and transfer cap allow when it plans several stripes or several
  announcements in a row, and it no longer re-requests a pushed part that is
  still queued behind the same peer's earlier parts
  ([#2850](https://github.com/zakura-core/zakura/pull/2850)).
- On Linux, a QUIC socket whose segmented send fails with `EIO` now resends
  the batch one datagram at a time instead of dropping it, and turns off
  segmentation offload only after three such failures in a row
  ([#2855](https://github.com/zakura-core/zakura/pull/2855)).
- Fixed two `p2p_stack = "dual"` nodes that can reach each other over TCP but
  not UDP, for example behind a firewall that opens only the TCP port, failing
  every handshake. The P2P v2 upgrade's native QUIC hand-off now gives up
  before the legacy handshake times out, so the nodes stay connected over the
  legacy protocol ([#2865](https://github.com/zakura-core/zakura/pull/2865)).
- A block that a legacy peer announces while its previous block is still
  verifying is now downloaded once that block finishes, instead of waiting up
  to 10 seconds for the syncer. The
  `gossip.source.queue.dropped.block.hash.count` metric is now
  `gossip.source.queue.deferred.block.hash.count`
  ([#2867](https://github.com/zakura-core/zakura/pull/2867)).
- Fixed the mempool verifying the scripts of a transaction that exceeds the
  4,000 signature operation limit for standard transactions before rejecting
  it. The limit is now checked before script verification
  ([#2901](https://github.com/zakura-core/zakura/pull/2901)).
- Use zcashd's port 18344 as the Regtest default port, and accept Regtest
  listeners and peers on that port. A Regtest config without a `listen_addr`
  port now listens on 18344 instead of 18233. Mainnet and Testnet still reject
  port 18344 ([#2906](https://github.com/zakura-core/zakura/pull/2906)).
- Rank Regtest peers on port 18344 with peers on other ports, instead of after
  them ([#2909](https://github.com/zakura-core/zakura/pull/2909)).
- Verbose transaction RPCs include post-quantum inputs and outputs in v7 transactions. ([#2921](https://github.com/zakura-core/zakura/pull/2921)).
- `zakurad rollback-state` keeps the balance row of a transparent address or
  post-quantum key that still holds an unspent zero-value output. Before, the
  next block that spent that output crashed the node on every start, and a
  later rollback below the output failed
  ([#2927](https://github.com/zakura-core/zakura/pull/2927)).
- The mempool counts the signature checks of post-quantum (PQ) inputs in the standard sigop total it checks before script verification, so a transaction over the total no longer runs PQ signature verification before storage refuses it. `Response::sigops()` returns the same block-limit total for block and mempool responses ([#2939](https://github.com/zakura-core/zakura/pull/2939)).
- The received total that the address and PQ key balance RPCs report saturates instead of overflowing in the non-finalized index and in the database format upgrade that rebuilds it, as the finalized index already did ([#2939](https://github.com/zakura-core/zakura/pull/2939)).
- Block templates now reserve the two empty PQ list counts in a v7 coinbase's transparent bundle. The reservation undercounted v7 coinbases with transparent outputs by two bytes, though unused coinbase data space has covered the gap in every template so far ([#2967](https://github.com/zakura-core/zakura/pull/2967)).
- A checkpoint-verified block that spends a coin with the wrong input kind is refused with an error instead of stopping the block writer ([#2973](https://github.com/zakura-core/zakura/pull/2973)).

### Security

- Bound legacy P2P response framing and decoded gossip. A responder stops at 8,192 frames per response, a requester accepts only the frames its responder's chunks need, and decoded gossip takes at most 8 places in the queue it shares with requests, no more than 2 from one peer ([#1564](https://github.com/zakura-core/zakura/pull/1564)).
- A peer with two header sync subscriptions can no longer make every page re-walk retained header ancestry without spending its walk meter. State now keeps a path continuation for each subscription a session may hold ([#2838](https://github.com/zakura-core/zakura/pull/2838)).
- A v2 header sync peer can no longer make this node re-walk retained header ancestry for free. Peers taking turns could evict each other's cached header paths, and a follower whose next header lacked a record could retry its empty page with each `Grant`, so each page or retry walked again. A page whose leases walked more retained headers than it carries now spends the connection's walk meter, and every page job waits while the meter owes a token ([#2839](https://github.com/zakura-core/zakura/pull/2839)).
- The mempool rejects a post-quantum (PQ) input script that a block would reject, such as an empty script or one that doesn't match its coin, with the PQ script error instead of as non-standard, so the peer that relayed its v7 transaction is banned as for any other invalid script ([#2939](https://github.com/zakura-core/zakura/pull/2939)).
- `zakurad start` refuses to run a build with the `nu8-private` feature on Mainnet, on the default Testnet, or on a configured Testnet that keeps public Testnet's network magic ([#2939](https://github.com/zakura-core/zakura/pull/2939)).

## [1.9.1] - 2026-12-07

### Added

- Added the `[mempool] reject_shielded_pools` setting and the `zakurad start --reject-shielded-pool` flag. They take `sapling`, `orchard` or `ironwood`, and the node then doesn't accept, relay or mine transactions with a bundle in a listed pool. It still accepts blocks that contain them. With `ironwood` listed, coinbases the node builds pay the miner address's transparent receiver ([#2876](https://github.com/zakura-core/zakura/pull/2876)).

### Changed

- Mainnet support ends after block 3,678,627, projected for December 14 at 11 PM Pacific. Actual timing depends on block production ([#2951](https://github.com/zakura-core/zakura/pull/2951)).

### Fixed

- Fixed the mempool verifying the scripts of a transaction that exceeds the
  4,000 signature operation limit for standard transactions before rejecting
  it. The limit is now checked before script verification
  ([#2901](https://github.com/zakura-core/zakura/pull/2901)).

## [1.9.0] - 2026-11-26

### Added

- Mining nodes push newly mined blocks to peers in the initial announcement
  group that advertise `NODE_BLOCK_PUSH`, saving one request round trip.
  The opt-in `network.push_relayed_blocks` setting also pushes blocks this
  node relays after it commits them, which can send an extra copy to a
  peer that already has the block
  ([#2537](https://github.com/zakura-core/zakura/pull/2537)).
- Added the binary `/submittrustedblock` endpoint, enabled through
  `rpc.enable_trusted_block_submission`. It can start relaying a new block
  before local validation and follows the RPC listener's cookie-authentication
  setting. Submit only final block bytes verified by a trusted full node,
  because peers can ban a relay that sends an invalid block. Zakura withdraws
  pending announcements and responses when a submission is rejected or
  times out. The endpoint returns `inconclusive` when it cannot establish
  the result, so the caller can retry
  ([#2534](https://github.com/zakura-core/zakura/pull/2534)).
- Added the opt-in `[network.block_download_score_and_hedge]` setting.
  With `enabled = true`, Zakura picks a legacy peer using recent response
  times and can send one backup request when a later announcer is likely
  to deliver sooner or the first request stalls. Peer and request events
  can trigger the backup. If you tried the feature in a development build,
  replace `[network.block_source_score]` and remove its `second_request`
  key
  ([#2572](https://github.com/zakura-core/zakura/pull/2572),
  [#2595](https://github.com/zakura-core/zakura/pull/2595),
  [#2596](https://github.com/zakura-core/zakura/pull/2596)).
- Added the `[mempool] implementation` setting. `default` and `classic` keep
  the pool nodes run today. `core` runs the new pool core, which is
  experimental
  ([#2502](https://github.com/zakura-core/zakura/pull/2502)).
- Added `tx-relay`, an experimental v2 P2P service that moves transactions
  between Zakura peers and hands them to the pool core. It is off by
  default. It runs only with `[network.zakura.tx_relay] enabled = true`, the
  v2 stack on, and `[mempool] implementation = "core"`. While a peer has a
  live `tx-relay` session, the legacy adapter leaves that peer's
  transactions to it. New `zakura.p2p.tx_relay.*` metrics count what it
  moves, and the existing `zakura.p2p.legacy.inbound.refused` counter gains
  a `type` label. The experimental `advert_delay` (2 s),
  `advert_window_full_tx` (4) and `advert_window_small_tx` (16) keys tune
  its fan-out
  ([#2503](https://github.com/zakura-core/zakura/pull/2503)).
- Added mempool metrics for canaries: the pool core exports how many
  transactions it pools and how many a reset took out that are not back
  yet, and `mempool.implementation` shows which pool the node resolved to
  ([#2506](https://github.com/zakura-core/zakura/pull/2506)).
- Added `zakura.p2p.tx_relay.registered`, which says whether the node
  registered `tx-relay`
  ([#2506](https://github.com/zakura-core/zakura/pull/2506)).
- `zakurad` now saves the Zakura P2P discovery book and reloads it at the next
  start, so a restarted node can reconnect to the native peers it already
  knew. The book follows `network.cache_dir`, including its disable setting.
  Every loaded record is re-verified
  ([#2395](https://github.com/zakura-core/zakura/pull/2395)).
- `getblockchaininfo` and verbose `getblock` report the NSM value balance as an
  `nsmValueBalance` object, in the same shape as a `valuePools` entry. It is
  `monitored` from the block before NU7 activation
  ([#2648](https://github.com/zakura-core/zakura/pull/2648)).
- The v2 peer-to-peer handshake offers the hybrid post-quantum key exchange
  X25519MLKEM768 ahead of X25519, so traffic between two upgraded nodes stays
  secret from a later quantum computer. Nodes without it still connect on
  X25519 in one round trip
  ([#2674](https://github.com/zakura-core/zakura/pull/2674)).
- Added `mining.miner_mesh`, off by default. When it is on, block templates name
  the node's v2 gateway in the coinbase so other mining pools can find it, and
  the node refuses to start unless v2 networking is on and its v2 node key is
  stable across restarts
  ([#2675](https://github.com/zakura-core/zakura/pull/2675)).
- A node with `mining.miner_address` set now counts the mining gateways named
  in the last two days of best-chain blocks and reports the count as
  `mining.mesh.*` metrics
  ([#2676](https://github.com/zakura-core/zakura/pull/2676)).
- Each node exports two totals for v2 handshakes.
  `zakura.quic.tls.key_exchange` counts completed key exchanges by `group`
  (`X25519MLKEM768`), including exchanges whose handshake later fails.
  `zakura.quic.tls.signature_verified` counts peer signatures by `scheme`
  (`ed25519_mldsa44`) after both signature checks pass
  ([#2682](https://github.com/zakura-core/zakura/pull/2682)).
- The trusted block endpoint can retain a mining proposal and serve the exact
  solved block to peers after local proposal verification or primary
  confirmation. Released jobs push the solved block directly to capable peers
  in the initial broadcast group by default. [#2702](https://github.com/zakura-core/zakura/pull/2702)
- Mining nodes now keep connections to the mining gateways that recent blocks
  name most often, while the node is synced to the chain tip
  ([#2686](https://github.com/zakura-core/zakura/pull/2686)).
- Added the `getminermeshinfo` admin RPC, which shows a node's miner mesh state:
  the gateways that recent blocks name, the connection places held for the
  best of them, how connection slots are used, and the node's v2 peers
  ([#2687](https://github.com/zakura-core/zakura/pull/2687)).
- A pool can use `mining.miner_mesh_gateways` on its template node so that its
  blocks announce the pool's public relay as its miner mesh gateway. The
  relay keeps connection places for other pools' gateways when `miner_mesh`
  is enabled. It can list its own template nodes in
  `mining.miner_mesh_template_nodes` to reserve places within its peer memory
  budget. Listed nodes can use those places after the normal handshake even
  when ordinary inbound slots are full. `getminermeshinfo` reports the gateway
  named in this node's coinbases in `announced_gateways` and marks listed
  template nodes with `template_node`
  ([#2759](https://github.com/zakura-core/zakura/pull/2759)).
- Added opt-in BPv1 block propagation on the `zakura` and `dual` P2P stacks.
  A miner commits an erasure-coded part root in its coinbase, and nodes relay
  each verified part as it arrives instead of waiting for the whole body.
  Enable it with `[network.zakura.bpv1] enabled = true`
  ([#2707](https://github.com/zakura-core/zakura/pull/2707)).
- A node with `mining.miner_address` set now also reports the blocks that name
  the busiest mining gateway, whether it announces itself, and the blocks that
  name it, as `mining.mesh.gateway.top_blocks`, `mining.mesh.announcing` and
  `mining.mesh.gateway.local_blocks`
  ([#2708](https://github.com/zakura-core/zakura/pull/2708)).
- The node now logs `mempool activated` once its mempool answers requests.
  With the pool core this comes shortly after `activating mempool`, which
  marks the decision to turn the mempool on, so a script that waits for a
  log line before calling an RPC such as `getblocktemplate` should wait for
  the new one ([#2752](https://github.com/zakura-core/zakura/pull/2752)).

### Changed

- With `trace_dir` set, the legacy request rows in `legacy_peer_request.jsonl` now follow
  `network.expose_peer_addresses`: they hold the peer's address when it is set and stay
  redacted when it is not. Each row also carries the peer's user agent, and a peer upgraded
  to Zakura gets one `peer_upgraded` row in `handshake.jsonl` with its trace label, its
  address under the same setting, and its user agent. The rows' `peer_id` column is now
  `connection_id`, the same number the connection's `legacy_gossip.jsonl` rows carry
  ([#2455](https://github.com/zakura-core/zakura/pull/2455)).
- Serving a block to several legacy peers uses less CPU by reusing its
  serialized bytes and sharing its checksum across requests
  ([#2556](https://github.com/zakura-core/zakura/pull/2556),
  [#2557](https://github.com/zakura-core/zakura/pull/2557)).
- When Zakura is still verifying a locally submitted block, it waits to
  download a peer's copy until local verification fails or five seconds
  pass. The wait leaves the peer-download slot available. Its duration
  and outcome are recorded in metrics and, when enabled, in
  `commit_state.jsonl`
  ([#2562](https://github.com/zakura-core/zakura/pull/2562)).
- The experimental core mempool builds each snapshot from the previous one,
  reducing CPU use as the pool fills
  ([#2591](https://github.com/zakura-core/zakura/pull/2591)).
- The `pool.route_inv.hedge.not_yet.count` and
  `pool.route_inv.hedge.no_candidate.count` metrics count decisions to send
  a backup block request. `pool.route_inv.hedge.held` shows how many
  downloads are waiting for one
  ([#2596](https://github.com/zakura-core/zakura/pull/2596)).
- A stalled v2 frame read now resets its session or one-shot request. Sibling
  services can keep using the connection. Header sync counts an unanswered
  subscription `Close` from the completion of its write. A second header-sync or
  block-sync stall on the same connection can close it without a peer fault
  ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- Inbound v2 handshakes now share a node-wide rate of 24 starts a second for
  each source validation state. The last 8 tokens go only to an address within
  its share of 3 starts a second, so a few busy addresses can't refuse the rest.
  The 10-second handshake deadline now starts when the connection is accepted.
  Every TLS start keeps its node and address charges
  ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- Discovery dispatch uses a wall-clock budget even when its receive queue fills.
  Header sync meters peer `Status` messages and locator walks for new
  subscriptions per connection, so reopening a session gets no fresh burst
  ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- The experimental `tx-relay` service uses less memory with many connected
  peers. It sizes each peer's request window based on recent deliveries
  and announces new transactions to the lowest-latency peers first
  ([#2623](https://github.com/zakura-core/zakura/pull/2623)).
- Finalized transaction bodies now move out of RocksDB into append-only
  static files in the state directory, in the background and at least 50
  blocks at a time. On first start the node upgrades its database in place
  to state format v32. Older releases can't open the upgraded database, so
  going back means a fresh sync or restoring a backup from before the
  upgrade ([#2146](https://github.com/zakura-core/zakura/pull/2146)).
- A Mainnet archive node grows by about 11 GB at the peak of the move,
  because the new static files sit next to the old RocksDB data until
  RocksDB frees it. Leave that much free disk. If a static file write
  fails, for example on a full disk, moves stop until zakurad restarts, so
  free space and restart it
  ([#2146](https://github.com/zakura-core/zakura/pull/2146)).
- Back up the `static_files` directory along with RocksDB, because a
  RocksDB checkpoint no longer holds finalized transaction bodies. Copy the
  whole state directory with zakurad stopped or take a filesystem snapshot,
  and don't hard link static files into a restore
  ([#2146](https://github.com/zakura-core/zakura/pull/2146)).
- Upgrade read-only RPC secondaries together with their primary, and stop
  them around `zakurad rollback-state`. A v31 secondary can't follow a v32
  primary, and rollback shortens static files in place
  ([#2146](https://github.com/zakura-core/zakura/pull/2146)).
- A pruned node that started as an archive used to keep serving old
  transaction bodies below its pruning marker. After the first static file
  move it treats them as pruned
  ([#2146](https://github.com/zakura-core/zakura/pull/2146)).
- With the experimental core mempool, a new block no longer scans the whole
  pool for conflicting and expired transactions, so its cost follows the
  block's size instead of the pool's
  ([#2636](https://github.com/zakura-core/zakura/pull/2636)).
- With the experimental `tx-relay` enabled, the
  `zakura.p2p.tx_relay.inv_ids` counter is now
  `zakura.p2p.tx_relay.have_ids`, because the announcement message is now
  called `Have`. Update dashboards that read the old name. The wire format
  is unchanged ([#2665](https://github.com/zakura-core/zakura/pull/2665)).
- Ranked competing equal-work blocks by announcement order when their bodies
  reach the verifier within 2 seconds, regardless of block size. A native
  header or a legacy single-block inventory message (`inv`) can reserve a
  place, including on nodes with native header sync disabled. On legacy paths
  the reservation covers the final hop. A late or unclaimed body is ranked by
  arrival, and the node preserves priority for its own mined block over an
  earlier rival announcement. The `sync.block.announcement_claim` counter
  and `sync.block.announcement_claim.age.seconds` histogram report by block
  size and claim source. The `sync.block.announcement_claim.refused` counter
  reports full-table refusals by source
  ([#2605](https://github.com/zakura-core/zakura/pull/2605)).
- Changed `zakura_consensus::router::init_with_read_state` to take the
  shared `AnnouncementClaims` table and a subscription to the committed
  non-finalized chains
  ([#2605](https://github.com/zakura-core/zakura/pull/2605)).
- Changed `zakura_network::init_with_zakura` to take a `BlockAnnouncementHook`
  for legacy single-block announcements
  ([#2605](https://github.com/zakura-core/zakura/pull/2605)).
- When legacy TCP warm-up is enabled, the default schedule sends two padded
  pings with 800,000 and 1,600,000 bytes of padding. This reduces the scheduled
  padding from about 5.67 MB to 2.4 MB. Existing ping size overrides retain the
  gradual ramp and the previous default for any omitted size. The concurrency
  limit also covers writes that are still finishing after the warm-up times out
  ([#2610](https://github.com/zakura-core/zakura/pull/2610)).
- `BlockObject::new` takes a new `nsm_value_balance` argument after
  `value_pools` ([#2648](https://github.com/zakura-core/zakura/pull/2648)).
- On Regtest, v2 peer exchange now carries loopback, private and unique-local
  addresses, so Regtest nodes on one host can find each other through peer
  exchange. Other networks are unchanged
  ([#2673](https://github.com/zakura-core/zakura/pull/2673)).
- A v2 dial's first message now spans two packets. A dial the node refuses,
  retries or ignores is counted once per packet in
  `zakura.quic.incoming.refused`, `.retried` and `.ignored` and in the
  `zakura.p2p.conn.retried.*` and `zakura.p2p.conn.rejected.*` counters
  ([#2674](https://github.com/zakura-core/zakura/pull/2674)).
- **Breaking for v2 P2P:** a node's ID is now the hash of the key list in
  the credential it proves in the TLS handshake, instead of its Ed25519
  public key, so every node's ID changes once. Key files don't change. The
  v2 handshake now requires the post-quantum hybrid key exchange
  X25519MLKEM768 and refuses a peer that offers only classical groups. The
  v2 protocol moves to version 4 (ALPN `p2p-v2/4`) with no overlap with
  version 3: nodes that run both stacks keep reaching older releases over
  the legacy protocol, and nodes that run only the v2 stack lose peers on
  older releases until those upgrade. Entries in `zakura.bootstrap_peers`
  and pinned `network.unconditional_peers` name a peer by its node ID, which
  a node prints for itself at startup, so existing entries need the peer's
  new ID ([#2679](https://github.com/zakura-core/zakura/pull/2679)).
- Raised `zakura-quic` to 2.0.0. `NodeId` is 32 opaque bytes, so
  `NodeId::key()`, `NodeId::verify_strict()` and the conversion from a
  `NodeKey` are removed; `NodeCredential` and `Conn::remote_key_list()` are
  added ([#2679](https://github.com/zakura-core/zakura/pull/2679)).
- **Breaking for v2 P2P:** v2 handshakes are now signed with a composite of
  Ed25519 and the post-quantum ML-DSA-44, and a peer is accepted only when
  both signatures verify. A node's ML-DSA-44 key derives from its existing
  key file, so no file changes, but every node's ID changes once more; this
  ships in the same release as the node ID change, so deployed IDs change
  once ([#2680](https://github.com/zakura-core/zakura/pull/2680)).
- `zakura-quic` 2.0.0 also removes `NodeKey::node_id()`, since a node ID now
  covers the ML-DSA-44 key too, and adds `ML_DSA_44_KEY_TAG`,
  `ML_DSA_44_KEY_BYTES`, `ML_DSA_44_SIGNATURE_BYTES` and
  `COMPOSITE_SIGNATURE_BYTES` ([#2680](https://github.com/zakura-core/zakura/pull/2680)).
- Raised the default v2 peer memory budget from 15 to 16 GiB to fund up to
  ten preferred mining gateways in addition to 92 ordinary peers. Explicit
  budgets fund ordinary peers first ([#2681](https://github.com/zakura-core/zakura/pull/2681)).

- Nodes hold zero gateway places until a gateway ranking is published. At an
  equal-score cutoff, a ranking update preserves the preferred gateway while
  its authenticated connection is open. Rust callers
  tracking the development branch must update their use of `HandshakeCounts`:
  `connections_full(inbound, cap)` was removed. Use `inbound_place_free(cap)`
  for pre-TLS inbound capacity and `free_ordinary_connections(cap)` for ordinary
  outbound capacity. The result of `claim_connection(node, inbound, cap)` changed
  from `bool` to `Result<SlotClass, SlotRefusal>`.
  Direct constructors of `ZakuraLocalLimits` also supply `max_preferred_connections`.
- At startup, `zakurad` replaces a default seed's pre-p2p-v2/4 node ID in
  `zakura.bootstrap_peers` with the seed's current ID, keeping the address
  as written. It also overwrites those IDs in the config file in place, so
  the change persists. Nothing else in the file changes, and the file keeps
  its owner, permissions and access control lists. Each replacement is
  logged with the old and new entry. A read-only file, or one zakurad can't
  write, is left alone with a warning, and the node uses the new IDs for
  that run. An old entry is left as it is when the list already names that
  seed by its current ID
  ([#2698](https://github.com/zakura-core/zakura/pull/2698)).
- A mining node prefers a mining gateway only once at least ten blocks of the
  last two days name it
  ([#2706](https://github.com/zakura-core/zakura/pull/2706)).
- The miner mesh coinbase marker names a mining gateway by the first 20 bytes
  of its v2 node ID, so the marker output takes 34 bytes instead of 46. In
  `getminermeshinfo`, `gateways[].node_id` is renamed `gateway_id`, and a
  gateway that two known nodes both match is reported as `ambiguous` and is not
  preferred
  ([#2720](https://github.com/zakura-core/zakura/pull/2720)).
- A block counts toward a mining gateway once it is 10 blocks below the tip
  instead of 100, so a newly announced gateway is preferred about four minutes
  after its tenth block
  ([#2722](https://github.com/zakura-core/zakura/pull/2722)).
- The miner mesh marker in coinbase outputs now starts with the tag `MR` instead of `MESH`, so the marker output takes 46 bytes ([#2709](https://github.com/zakura-core/zakura/pull/2709)).
- **Breaking for v2 P2P:** the v2 handshake's key exchange moves to NIST
  security category 5, X25519MLKEM1024, and handshakes are signed with a
  composite of Ed25519 and ML-DSA-65 (category 3). Every node's ID changes
  again and the v2 protocol moves to version 5 (ALPN `p2p-v2/5`) with no
  overlap with version 4, so nodes on v1.9.0-rc2 reach this release only
  over the legacy protocol. Key files don't change, but entries in
  `zakura.bootstrap_peers` and pinned `network.unconditional_peers` name a
  peer by its node ID, which a node prints for itself at startup. Zakura
  updates built-in seed entries in `zakura.bootstrap_peers` directly from
  their version 3 IDs to version 5. Update other pins to the peer's new ID.
  The dialer sends an additional 1,200-byte
  datagram with its hello so a normal dial still completes in one round
  trip. Each handshake moves about 17.5 KB in place of 12.5 KB ([#2723](https://github.com/zakura-core/zakura/pull/2723)).
- `zakura-quic` replaces `ML_DSA_44_KEY_TAG`, `ML_DSA_44_KEY_BYTES` and
  `ML_DSA_44_SIGNATURE_BYTES` with `ML_DSA_65_KEY_TAG`, `ML_DSA_65_KEY_BYTES`
  and `ML_DSA_65_SIGNATURE_BYTES`, and `COMPOSITE_SIGNATURE_BYTES` grows to
  3,373 ([#2723](https://github.com/zakura-core/zakura/pull/2723)).
- Zakura generates the ML-DSA signing key when it loads the node identity and
  reuses it across handshakes ([#2723](https://github.com/zakura-core/zakura/pull/2723)).
- With BPv1 enabled, nodes announce their verified parts to the block's proposer, so the proposer's trace records when each neighbour obtained each part ([#2726](https://github.com/zakura-core/zakura/pull/2726)).
- The BPv1 coinbase commitment output now starts with the tag `BP` instead of `BPV1`, so the output takes 46 bytes, and a long poll returns a BPv1 template on a new tip without building its coinbase again ([#2727](https://github.com/zakura-core/zakura/pull/2727)).
- With BPv1 enabled, a block submitted through the trusted block submission endpoint is now published over BPv1 once it commits. Before, only `submitblock` published solved blocks over BPv1 ([#2729](https://github.com/zakura-core/zakura/pull/2729)).
- Nodes whose P2P stack runs v2 (`dual` or `zakura`) now run the pool core
  and `tx-relay` by default. Testnet and Regtest default to `dual`, so they
  move to the core. Mainnet defaults to `legacy` and keeps today's pool
  unless its operator turned on v2. `[mempool] implementation = "default"`
  now resolves from the stack, and `[network.zakura.tx_relay] enabled` now
  defaults to true, so `tx-relay` follows the pool. Set
  `[mempool] implementation = "classic"` to go back to today's pool and turn
  `tx-relay` off, or `[network.zakura.tx_relay] enabled = false` to keep the
  core without `tx-relay`. A value written in a node's own config still wins
  ([#2732](https://github.com/zakura-core/zakura/pull/2732)).

- Raised the default v2 peer memory budget from 16 to 17 GiB, so a node
  running `tx-relay` still funds 92 ordinary peers and ten preferred mining
  gateways. Config load now checks an explicit budget without `tx-relay`'s
  shares, so a v2 node set to `classic` loads with the same budget as before
  ([#2732](https://github.com/zakura-core/zakura/pull/2732)).
- A transaction's block production fee weight ratio is no longer capped at 13,
  so mempool fee metrics report how much each transaction pays above the
  conventional fee ([#2739](https://github.com/zakura-core/zakura/pull/2739)).
- Extended Mainnet support through block 3,660,343, with end of support
  expected around December 10, 2026
  ([#2742](https://github.com/zakura-core/zakura/pull/2742)).
- A later release can add or retire a v2 signature key without changing how
  peers reach a node. A dial to the node ID a peer had before it added a key
  still connects, the node is then tracked under its new ID, and a retired
  key stays in the credential as a 32-byte fingerprint, which keeps the node
  ID. These rules ship with protocol version 5 (ALPN `p2p-v2/5`), so they
  need no further break. A `zakura.bootstrap_peers` entry that names a peer
  by an earlier node ID keeps working and logs one warning per start that
  asks for the new ID. A preferred gateway that returns to its original ID
  can reclaim its reserved place even when ordinary slots are full. The
  next reachable gateway can use the place while the rollback probe waits.
  Discovery preserves room for configured bootstrap peers when a preferred
  gateway answers under an ordinary node ID.
  The miner mesh report recognizes a connected gateway under its earlier ID
  even after discovery evicts its earlier address record.
  A pinned `network.unconditional_peers` entry still
  matches its node ID exactly and needs the new ID
  ([#2744](https://github.com/zakura-core/zakura/pull/2744)).
- `zakura-quic` adds `Conn::dialed_id()`, `CredentialKey`,
  `NodeCredential::with_fingerprint_only()` and
  `CredentialError::FingerprintOnly`. `NodeCredential::from_entries` takes
  either full keys or `CredentialKey` values. `Conn::remote_id()` can differ
  from the dialed node ID when the peer has added a key
  ([#2744](https://github.com/zakura-core/zakura/pull/2744)).
- A pinned `network.unconditional_peers` entry and a preferred mining
  gateway's held connection place now follow a peer that adds a v2 signature
  key. A pin that names the node ID the peer had before keeps working: the
  peer counts as connected and its address stays exempt while its connection
  proves the pinned ID, and the node logs one warning per start that asks
  for the new ID. A gateway that blocks still name by its earlier node ID
  keeps its held place under its new node ID, whether the node dials it or
  it calls in, and `getminermeshinfo` reports it as `preferred` and
  connected. Two connected nodes that prove one gateway's ID make it
  `ambiguous`. A returning gateway can displace a lower-ranked gateway only
  while preserving the node's outbound reserve. A dialed gateway stays
  connected in its ordinary slot while it waits for promotion. No node ID, record or
  protocol version changes
  ([#2766](https://github.com/zakura-core/zakura/pull/2766)).
- `zakura-quic` adds `Conn::remote_earlier_ids()`, the earlier node IDs a
  connection's peer proved in its handshake, in both directions, and
  `MAX_EARLIER_NODE_IDS`
  ([#2766](https://github.com/zakura-core/zakura/pull/2766)).
- V2 discovery records allow room for a post-quantum signature and its public
  key. The discovery requester checks the reply length against its query before
  reading the payload. Each admitted v2 connection budgets 584,304 more bytes.
  The default `network.zakura.peer_memory_budget_bytes` still funds the default
  connection count. A custom budget can now fund several fewer connections.
  If it funds fewer than the minimum, the node refuses to start. Raise the
  budget or reduce the configured QUIC windows or handshake headroom
  ([#2768](https://github.com/zakura-core/zakura/pull/2768)).
- A v2 node key list may now hold 32 entries, where the limit was 4, so a
  node ID can take 30 more signature keys over its lifetime before a
  protocol break. A dial to a node ID that a peer had before it added keys
  is now accepted only when that ID names the first entries of the peer's
  current key list, in order. A later release therefore adds each key
  after the ones a node already has. Nodes with today's two keys keep
  their node IDs, and nothing changes for them on the wire. A v2 discovery
  record may now be up to 9,601 bytes, where the limit was 8,649, because
  it carries the whole key list. Each admitted v2 connection budgets
  70,448 more bytes. The default
  `network.zakura.peer_memory_budget_bytes` still funds the default
  connection count. A custom budget may fund fewer connections after the
  upgrade. If it can no longer fund the minimum number of connections, the
  node refuses to start. To keep the same capacity, increase the budget
  by 70,448 bytes per admitted connection before upgrading
  ([#2770](https://github.com/zakura-core/zakura/pull/2770)).
- `zakura-quic` raises `MAX_NODE_KEYS` to 32 and `MAX_NODE_KEY_LIST_BYTES`
  to 1,089, keeps `MAX_CREDENTIAL_BYTES` at 10,385 as a limit on the whole
  credential, and adds `CredentialError::TooLong` for a credential above
  it ([#2770](https://github.com/zakura-core/zakura/pull/2770)).
- A v2 discovery record is now signed with the node's ML-DSA-65 key as well
  as its Ed25519 key, and a node refuses a record without both signatures.
  The record carries the ML-DSA-65 public key and signature in its
  extension area, so a default node's record grows from 361 to 5,630 bytes
  and the outgoing `Peers` budget rises to 67,562 bytes, enough for 12
  signed records of that size. A native discovery stream sends the full
  `Hello` on connection and when the signed record changes. Peer queries slow
  from 15 to 60 seconds while the node meets its ordinary connection target
  and has at least two dialable spares. Live-service queries continue every
  15 seconds. Discovery-only connections allow up to eight seconds for the
  dialer to import the reply, and close early when the exchange finishes.
  A node running this release rejects an Ed25519-only discovery record
  from an earlier `p2p-v2/5` build and disconnects, so upgrade a fleet
  in one pass
  ([#2772](https://github.com/zakura-core/zakura/pull/2772)).

### Removed

- Removed the end-of-support opt-out and restored the mandatory Mainnet halt
  after block 3,660,343, the cutoff projected for December 10, 2026
  ([#2757](https://github.com/zakura-core/zakura/pull/2757)).

### Fixed

- Restoring the discovery peer book at startup preserves a newer live
  sighting of the same peer record
  ([#2772](https://github.com/zakura-core/zakura/pull/2772)).
- Count inbound TLS attempts and control handshakes against one pending budget,
  so outbound dials cannot exceed the limit while inbound TLS attempts remain
  pending ([#2337](https://github.com/zakura-core/zakura/pull/2337)).
- Limit the entire v2 control handshake to ten seconds in both directions, so
  peers cannot extend an inbound claim or a dial's pending-handshake permit by
  pacing successive control steps
  ([#2337](https://github.com/zakura-core/zakura/pull/2337)).
- Close v2 connections neutrally when their handshake captures an obsolete
  capability generation, so an in-flight handshake cannot miss header-sync
  renegotiation ([#2337](https://github.com/zakura-core/zakura/pull/2337)).
- Limit failed inbound v2 handshake attempts per address with a refundable
  cadence derived from the connection limit and dialer backoff: sixteen tokens
  and sixteen tokens per second by default. Validated and unvalidated sources
  have separate ledgers, so spoofed Initials can't lock out an honest
  address. An empty bucket answers an unvalidated source with Retry and a
  validated one with Refuse, counted by `zakura.p2p.conn.retried.cadence`
  and `zakura.p2p.conn.rejected.cadence`
  ([#2337](https://github.com/zakura-core/zakura/pull/2337)).
- Drop a closed v2 QUIC connection's state within three seconds, so a peer
  with a long or delayed return path cannot hold a closing-connection slot for
  three of its probe timeouts
  ([#2337](https://github.com/zakura-core/zakura/pull/2337)).
- Nodes start successfully when `ZAKURA_TRACE_PEER_NAMES` names fleet peers for
  the gossip trace, instead of rejecting it as an unknown configuration field
  ([#2455](https://github.com/zakura-core/zakura/pull/2455)).
- The mempool no longer remembers a transaction as rejected when its
  verification failed on this node, such as a failed median-time lookup, so
  resending it before the next block can admit it
  ([#2502](https://github.com/zakura-core/zakura/pull/2502)).
- On macOS, the raw trace endpoint returns HTTP 403 when a requested table is a
  Unix socket ([#2534](https://github.com/zakura-core/zakura/pull/2534)).
- Preserve a concurrent block announcement from another peer when a pushed
  body is rejected
  ([#2537](https://github.com/zakura-core/zakura/pull/2537)).
- Fixed Windows nodes ignoring the existing state database after a major
  database format upgrade and syncing from genesis instead
  ([#2563](https://github.com/zakura-core/zakura/pull/2563)).
- The internal miner now switches from a coinbase-only block template to one with
  transactions on the same tip, instead of mining an empty block whenever the first
  template after a new tip had no transactions
  ([#2586](https://github.com/zakura-core/zakura/pull/2586)).
- The internal miner no longer keeps solving a replaced block template when the
  update arrives during an Equihash attempt that finds no solutions
  ([#2586](https://github.com/zakura-core/zakura/pull/2586)).
- Stop Zakura block sync from requesting a block it already verified after a
  reorg moves the verified tip past queued downloads. The reset now drops that
  retired work instead of leaving it queued until the next block commits
  ([#2597](https://github.com/zakura-core/zakura/pull/2597)).
- Block sync keeps an in-flight download when a competing block commits at the
  same height and the requested block is still on the selected header chain.
  While the chains diverge, peers are offered blocks through their shared parent.
  ([#2598](https://github.com/zakura-core/zakura/pull/2598)).
- The block-sync liveness deadline allows the next body a peer owes to transfer
  at 256 KiB/s. Returned ranges and new requests add no time, so re-issuing work
  cannot move it ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- Fixed a delayed block-verification verdict penalizing a peer's replacement
  connection; the verdict now applies to the connection that supplied the block
  ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- Fixed a peer's answer from another chain after a reorg closing its whole v2
  connection; the node now resets only the block-sync session and requeues the
  heights ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- Fixed the discovery dial history growing without a cap; it now keeps at most
  32,768 entries ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- Fixed a replaced v2 connection releasing its per-IP slot while the old
  connection still ran
  ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- Fixed nodes with pruned storage downloading old blocks they had already
  finalized each time a peer announced them
  ([#2612](https://github.com/zakura-core/zakura/pull/2612)).
- Fixed legacy transaction downloads failing with `notfound` when the peer that
  advertised the transaction was busy: the download now waits up to 2 s for that
  peer instead of asking a peer that doesn't have the transaction yet
  ([#2617](https://github.com/zakura-core/zakura/pull/2617)).
- With `[mempool] implementation = "core"`, a legacy peer can no longer hold
  more than five undecided transactions by sending children whose parents
  are missing: the pool core now ends an admission at the peer's 73 s
  deadline before its slot is freed. A peer re-advertising ids that are
  already being fetched no longer loses its new ids for lack of a slot
  ([#2619](https://github.com/zakura-core/zakura/pull/2619)).
- With `[mempool] implementation = "core"`, a transaction waiting on missing
  parents is checked again at once for the first two parents to arrive per
  block, then at most every 10 s, instead of once per arriving parent
  ([#2619](https://github.com/zakura-core/zakura/pull/2619)).
- Header sync now takes equal peer offers in arrival order, so peers that
  reconnect under fresh keys or overstate their chain work can't keep an
  honest peer's headers from being requested
  ([#2638](https://github.com/zakura-core/zakura/pull/2638)).
- With the experimental `tx-relay` enabled, a new connection accepts at
  most its peer's 544 KB `Have` opening allowance plus what 256 KB/s earns
  since the handshake, instead of about 44 MB
  ([#2637](https://github.com/zakura-core/zakura/pull/2637)).
- Verbose `getblock` omits `valueDelta` when the parent block's balances are
  missing, instead of reporting each whole balance as the block's change
  ([#2648](https://github.com/zakura-core/zakura/pull/2648)).
- The built-in Mainnet and Testnet v2 bootstrap peers, and the default
  config's `zakura.bootstrap_peers`, now name the seeds by their
  post-quantum node IDs, so a v2-only node can bootstrap again
  ([#2698](https://github.com/zakura-core/zakura/pull/2698)).
- Overlapping deliveries of one block from legacy gossip, block sync, and BPv1 now verify the block's transactions once; the later deliveries return a duplicate ([#2726](https://github.com/zakura-core/zakura/pull/2726)).
- With BPv1 enabled, BPv1 leaves blocks more than 16 above the verified tip to block sync, applies blocks only while native sync owns applies, and times out a stuck submission after two minutes ([#2726](https://github.com/zakura-core/zakura/pull/2726)).
- With BPv1 enabled, a node checks the coinbase binding, height, target, and proof of work of block metadata whose parent header is unknown before it holds the metadata, and it closes peers that send invalid ones ([#2728](https://github.com/zakura-core/zakura/pull/2728)).
- With BPv1 enabled, block metadata that waits for its parent resumes when header sync moves the best header past the parent to the block itself, so the block still arrives through BPv1 ([#2728](https://github.com/zakura-core/zakura/pull/2728)).
- With BPv1 enabled, a node now closes every peer that sent the same failed block metadata, and it checks a relay's differing copy before it falls back to block sync ([#2730](https://github.com/zakura-core/zakura/pull/2730)).
- With BPv1 enabled, a node now closes a peer that repeats a retired block's metadata, or that reuses or overlaps a part request before the node writes that request's end ([#2730](https://github.com/zakura-core/zakura/pull/2730)).
- With BPv1 enabled, a block keeps BPv1's body claim while it verifies, so block sync no longer downloads a second copy, and verification falls back to block sync after two minutes ([#2731](https://github.com/zakura-core/zakura/pull/2731)).
- With BPv1 enabled, a retryable verdict on a block whose parent is not committed keeps the assembled body and resubmits it once the parent commits, instead of downloading the block again ([#2731](https://github.com/zakura-core/zakura/pull/2731)).
- With BPv1 enabled, the block whose parent is the verified tip always gets a BPv1 slot, even when every slot holds a block waiting on its parent ([#2731](https://github.com/zakura-core/zakura/pull/2731)).
- Recover stalled dual nodes near the chain tip sooner when legacy peers have blocks ahead
  ([#2748](https://github.com/zakura-core/zakura/pull/2748)).
- With BPv1 enabled, a peer that reconnects while one of its blocks is in admission now gets the block's metadata on its new connection, so the node pulls the block's parts from it instead of offering it the same pull request repeatedly until the block falls back to block sync ([#2761](https://github.com/zakura-core/zakura/pull/2761)).
- With BPv1 enabled, a peer's replaced connection no longer cancels the part buffer charge of a part that its new connection delivered, so the node stores that part ([#2761](https://github.com/zakura-core/zakura/pull/2761)).
- With BPv1 enabled, a peer's replaced connection no longer releases a pull request that its new connection holds, so the node no longer requests the same part twice after a reconnect ([#2761](https://github.com/zakura-core/zakura/pull/2761)).
- With BPv1 enabled, a peer's replaced connection now releases its pending pull requests and pushes when it ends, and an ended connection no longer clears what the peer's new connection already announced, so the node keeps pulling from a peer that reconnects ([#2761](https://github.com/zakura-core/zakura/pull/2761)).
- With BPv1 enabled, a part that a reconnected peer pushes again on its new connection stays expected when the old connection ends, keeps the time by which the node expected it, and can't be taken back by a late message from the old connection. The node can also pull a part from the new connection that the old connection had been pushing ([#2761](https://github.com/zakura-core/zakura/pull/2761)).

### Security

- Header sync counts a filled page reservation as progress only after the round
  stages a fair share of headers (250), so a peer that advertises one-header
  pages can't hold its round with one header per request timeout. A round that
  starts its validation gets a fresh request deadline
  ([#2604](https://github.com/zakura-core/zakura/pull/2604)).

- Header sync now stops starting Equihash checks after the first invalid header
  and checks a page's credit before hashing it, and discovery checks a `Hello`'s
  network and chain before its signature
  ([#2604](https://github.com/zakura-core/zakura/pull/2604)).
- With the experimental `tx-relay` enabled, orphan transactions and late
  `notfound` answers now shrink a peer's request window, and tx-relay
  fetches can hold at most 250 of the pool core's 500 slots, so peers can't
  crowd out local submissions, legacy peers or re-admissions after a reset
  ([#2634](https://github.com/zakura-core/zakura/pull/2634)).

## [1.8.9] - 2026-11-16

### Added

- `network.unconditional_peers` now also takes a DNS name with a port, such as
  `"peer.example.com:8233"`. Zakura looks the name up before each dial, and
  never while that peer is connected, so it follows a peer that comes back at a
  new address without a config change or a restart. It dials one address from
  the answer at a time, starting with the first it can dial and moving to the
  next on each later attempt, so each peer needs a name of its own. The address
  it dialed last is treated like a listed address. When a lookup fails, Zakura
  dials the last address again. A name without a port fails config load
  ([#2478](https://github.com/zakura-core/zakura/pull/2478)).
- A listener now keeps the inbound seat of a peer that was connected for 2
  hours reserved for that peer's IP for 3 minutes after the connection
  closes, so a node that restarts can reconnect to a full listener. At most a
  tenth of the inbound limit is held at once. The new counters
  `peer.inbound.held_seats.held`, `peer.inbound.held_seats.taken_back` and
  `peer.inbound.held_seats.refused` count the holds
  ([#2493](https://github.com/zakura-core/zakura/pull/2493)).
- A node now dials a peer before other candidates for 5 minutes after an
  outbound connection to it that was open for 10 minutes ends, so a node that
  restarts gets back the peers that had dialed it. Each redial still waits the
  119 s reconnection delay. The new counters
  `address_book.redial.started.total` and
  `address_book.redial.reconnected.total` count these peers
  ([#2497](https://github.com/zakura-core/zakura/pull/2497)).
- A DNS name in `network.unconditional_peers` can be pinned to the peer's node
  ID, such as `"<node id>@peer.example.com:8233"`. The name's address is then
  only exempt from scoring and bans while a P2P v2 connection proves that node
  ID, so a changed DNS answer, or someone else at the peer's old address, gets
  no exemption. A connection to the name that stays on the legacy protocol
  can't prove the node ID, so Zakura closes it. A pin needs
  `network.p2p_stack = "dual"`, and config load fails
  without it. A node that runs both stacks warns about each unpinned name
  ([#2505](https://github.com/zakura-core/zakura/pull/2505)).

### Changed

- Reduced state-service overhead when processing new blocks by comparing the
  verified best chain by block hash instead of copying every retained header
  reference
  ([#1444](https://github.com/zakura-core/zakura/pull/1444)).
- Blocks and transactions from peers and RPC requests that are larger than the
  2,000,000-byte block size limit are now rejected before they are parsed,
  including legacy `block` and `tx` messages whose bodies exceed the limit
  ([#1491](https://github.com/zakura-core/zakura/pull/1491)).
- `zakura-chain`: the block and transaction parsers no longer enforce the block
  size limit. Decode untrusted input with the new `Block::zcash_deserialize_bounded`
  and `Transaction::zcash_deserialize_bounded`. `ZcashReader::with_limit` is
  removed ([#1491](https://github.com/zakura-core/zakura/pull/1491)).
- Builds without the `sprout` feature no longer build the Sprout note
  commitment tree. The first block whose Sprout commitments they skip marks
  the database, and a build with `sprout` refuses to open a marked database
  until its tip is past NU7 and the last checkpoint. The state database
  format moves to 31.0.0; existing databases are reused in place, and older
  releases cannot open them
  ([#2204](https://github.com/zakura-core/zakura/pull/2204)).
- `getblocktemplate` builds a template for a miner paid to a transparent
  address without handing the build to another thread, which removes a wait
  that was longer than the build itself when a new block arrives. Templates
  that need a proof for a shielded miner reward are built as before, and
  templates are still built one at a time
  ([#2342](https://github.com/zakura-core/zakura/pull/2342)).
- Reduced CPU use at the chain tip by no longer re-checking the keys of
  already authenticated peers on every peer-discovery message
  ([#2407](https://github.com/zakura-core/zakura/pull/2407)).
- Reduced CPU use under transaction load by no longer copying the chain tip
  block's transaction list on every chain tip read
  ([#2419](https://github.com/zakura-core/zakura/pull/2419)).
- Reduced the CPU a node at the chain tip spends on each new block by no longer
  visiting every block and every index partition when it copies its in-memory
  chains ([#2433](https://github.com/zakura-core/zakura/pull/2433)).
- Peer misbehavior reports on the legacy P2P stack are no longer batched or
  dropped. Scores add up per IP address across ports, and a peer is banned as
  soon as its score reaches the threshold, instead of up to five seconds
  later. Previously, reports that arrived while the address book was busy
  could be lost, so some misbehaving peers were never banned. The new
  `address_book.misbehavior.banned.total` metric counts bans
  ([#2444](https://github.com/zakura-core/zakura/pull/2444)).
- `zakura-network`: misbehavior reporting moves to a new `MisbehaviorReporter`.
  `zakura_network::init` and `init_with_zakura` return it instead of an
  `mpsc::Sender<(PeerSocketAddr, u32)>`, and the handshake builder takes it
  with `with_misbehavior` instead of `with_bans`. `MetaAddr::misbehavior`,
  `MetaAddr::new_misbehavior`, `MetaAddrChange::UpdateMisbehavior` and
  `MetaAddrChange::misbehavior_score` are gone
  ([#2444](https://github.com/zakura-core/zakura/pull/2444)).

<!-- release-readiness: allow-patch; reason: The release owner approved v1.8.9 as a patch. Node operators get backwards-compatible additions and behavior changes, and library crates keep independent SemVer bumps for their API changes. -->
- `zcash.net.peers.cache` no longer has a `remote_ip` label: each peer cache
  write adds the number of cached peers to one series per cache file. The
  per-address series grew with uptime and were never removed, so long-running
  nodes served a much larger metrics page. Update dashboards and alerts that
  select or group this metric by `remote_ip`
  ([#2477](https://github.com/zakura-core/zakura/pull/2477)).
- `zakura-rpc`: the indexer client's `BlockAndHash::decode` and
  `BlockAndHeight::decode` now reject blocks larger than the 2,000,000-byte
  block size limit before parsing them
  ([#2489](https://github.com/zakura-core/zakura/pull/2489)).
- Reduced CPU use during block sync by no longer re-checking the keys of
  already authenticated peers each time block-sync candidates are published
  ([#2490](https://github.com/zakura-core/zakura/pull/2490)).
- A long-polling `getblocktemplate` request now checks the mempool every
  2 seconds instead of every 5, so new transactions reach miners' templates
  sooner ([#2526](https://github.com/zakura-core/zakura/pull/2526)).

### Fixed

- The inbound service now answers an empty `getheaders` request with an empty
  `headers` message instead of no reply, so a zcashd-compat sidecar peer no
  longer times out and churns through reconnects at tip-parity
  ([#1180](https://github.com/zakura-core/zakura/pull/1180)).
- Fixed `getblockheader` and `getblock` (verbosity 1 and 2), so that they do
  not report a failure of the state service as a missing block. They now
  return -1 with the original error message. A block that is not in the best
  chain still gives -5 for a hash and -8 for a height
  ([#2482](https://github.com/zakura-core/zakura/pull/2482)).
- Extended the bundled Testnet checkpoints past NU7 activation to height
  4,618,666, so default builds without the `sprout` feature can sync Testnet
  from genesis again ([#2494](https://github.com/zakura-core/zakura/pull/2494)).

### Security

- The Prometheus metrics endpoint now serves at most 16 connections at once,
  closes connections that send no request headers within 30 seconds or stay
  open longer than 120 seconds, and waits before retrying failed accepts, so
  idle clients can no longer exhaust the node's file descriptors
  ([#1615](https://github.com/zakura-core/zakura/pull/1615)).

## [1.8.8] - 2026-11-14

### Added

- With `network.zakura.trace_dir` set, legacy peer connections write
  `legacy_gossip.jsonl`: each block announcement sent to a peer, the peer's
  request for that block, and the block being sent to it or found missing.
  They also write the announcements each peer sends, up to 16 a minute for
  each connection. Requests for blocks this node did not announce to that
  peer are not written, so what a peer sends cannot make the file grow
  without bound. Rows never hold a peer's address. The `ZAKURA_TRACE_PEER_NAMES`
  environment variable (`name=ip` pairs separated by commas) names the peers an
  operator wants to tell apart
  ([#2446](https://github.com/zakura-core/zakura/pull/2446)).

### Changed

- `network.unconditional_peers` now also keeps its peers connected. Zakura
  dials every entry that names one address, and dials it again whenever no
  connection to that peer is open in either direction. An entry can give the
  port to dial, such as `"192.0.2.1:8233"`. An entry without a port is dialed
  on the network's default port, and a CIDR range is only dialed when it covers
  a single address. Each dialed address adds one outbound and one inbound
  connection slot on top of the connection limits. The inbound slots are a pool
  that only listed peers can use, so a node whose other inbound slots are full
  still accepts a listed peer that dials it. One IP holds at most
  `max_connections_per_ip` of these slots. Zakura's other outbound dials leave
  a listed address's IP the room the listed peer needs. Zakura also
  lets these peers reconnect inbound without its usual wait between connections
  from one IP. IP addresses that an existing config
  already lists start being dialed after the upgrade, and a listed peer that
  accepts no connections costs one failed dial every ten minutes once its delay
  has grown
  ([#2389](https://github.com/zakura-core/zakura/pull/2389)).
- Start up to 50 legacy startup peer connection attempts at once, and start the
  next one as soon as an attempt completes, instead of spacing attempts 100 ms
  apart. The total startup peer target and per-IP limits still apply
  ([#2396](https://github.com/zakura-core/zakura/pull/2396)).
- Reduced the CPU a node spends keeping its peer address metrics up to date,
  which was the largest single CPU cost of an idle node at the chain tip
  ([#2409](https://github.com/zakura-core/zakura/pull/2409)).
- Reduced CPU use when encoding blocks and transactions with Orchard, Ironwood
  or Sapling bundles, and when serving blocks to peers, by no longer copying
  each bundle before writing it
  ([#2421](https://github.com/zakura-core/zakura/pull/2421)).
- Legacy connections now reuse recently calculated large-block checksums,
  reducing repeated hashing when several peers request the same block.
  Concurrent sends can still each calculate a checksum before it is remembered
  ([#2424](https://github.com/zakura-core/zakura/pull/2424)).
- The `error` label of `zakura.net.in.errors` and the `reason` label of
  `mempool.failed.verify.tasks.total` now name the error kind, such as `io`,
  `parse`, `invalid` or `download_failed`, instead of the full error message.
  Peers could otherwise create an unbounded number of metric series. Update
  dashboards and alerts that match full error messages on these labels
  ([#2439](https://github.com/zakura-core/zakura/pull/2439)).
- The start time in a trace row's `process_trace_id` is now the moment the
  row's `ts` counts from, so adding the two gives the row's wall-clock time.
  Before, the two were read at different moments and could be seconds apart
  ([#2446](https://github.com/zakura-core/zakura/pull/2446)).
- With `[network.zakura] trace_dir` set, `zakurad` now moves to the file at a
  trace table's path within about a second when its own file was renamed,
  deleted or replaced, so trace files can be rotated by renaming them without
  losing rows
  ([#2449](https://github.com/zakura-core/zakura/pull/2449)).
- The continuous profiler finishes reading a renamed trace table across bounded
  reads before switching files, truncating it, or rotating again, preserving rows
  in large backlogs even while the node is delayed before opening a replacement.
- Legacy P2P message checksums are calculated with `ring`'s SHA-256, which
  uses the vector instructions of CPUs that lack SHA instructions. On such a
  mainnet node, serving old blocks to syncing peers used 32% less CPU per MB
  and one connection delivered blocks about 50% faster. Checksum values are
  unchanged
  ([#2450](https://github.com/zakura-core/zakura/pull/2450)).
- Calculate block-header hashes, transaction Merkle-tree hashes, and transaction
  IDs for versions one through four with `ring`, preserving the existing hash
  values ([#2457](https://github.com/zakura-core/zakura/pull/2457)).
- Made Sprout JoinSplit proof and signature verification opt-in with the `sprout`
  Cargo feature. Builds using post-NU7 snapshots do not need it; verifying
  pre-NU7 blocks above the last checkpoint, including Testnet sync from genesis
  with the current checkpoints, requires `--features sprout`
  ([#2466](https://github.com/zakura-core/zakura/pull/2466)).
- Sped up mempool cleanup after new blocks by finding conflicting transactions
  through spend-owner indexes instead of scanning the entire pool
  ([#2467](https://github.com/zakura-core/zakura/pull/2467)).
- Sped up mempool expiry cleanup after new blocks by indexing expiry heights
  instead of scanning transactions that are not due to expire
  ([#2468](https://github.com/zakura-core/zakura/pull/2468)).
- Reduced mempool cleanup work after new blocks by batching transaction removals,
  dependency-order updates and metric reports while retaining unmined children
  of confirmed transactions
  ([#2469](https://github.com/zakura-core/zakura/pull/2469)).
- Sped up pending transaction gossip cleanup after mining or invalidation by
  removing changed IDs directly instead of scanning the advertisement backlog
  ([#2470](https://github.com/zakura-core/zakura/pull/2470)).
- Removed the retired Sprout nullifier index from mempool storage. Sprout
  JoinSplits are now rejected by mempool policy even on custom pre-NU7 networks;
  historical block verification remains available with the `sprout` feature
  ([#2471](https://github.com/zakura-core/zakura/pull/2471)).
- Reduced mempool ordering maintenance during admission and block cleanup by
  caching ordering scores and refreshing only surviving transactions whose
  priorities change
  ([#2473](https://github.com/zakura-core/zakura/pull/2473)).
- Reduced how often the state service exports RocksDB metrics from every 30
  seconds to every 5 minutes. The `zakura.state.rocksdb.*` gauges and the
  `size_on_disk` RPC estimate now refresh at that interval
  ([#2475](https://github.com/zakura-core/zakura/pull/2475)).
- Retained the approved v1.8.8 node patch version for the pending operational,
  performance, tracing, and build changes. Builds that verify pre-NU7 blocks
  above the last checkpoint still require the documented `sprout` feature
  ([#2466](https://github.com/zakura-core/zakura/pull/2466),
  [#2479](https://github.com/zakura-core/zakura/pull/2479)).

<!-- release-readiness: allow-patch; reason: The release owner approved the pending node operational, performance, tracing, and documented Sprout build-feature changes for v1.8.8. Library-only API cleanup is excluded from the node changelog and retains independent crate SemVer checks. -->

### Fixed

- Scale NU7 reissuance to custom halving intervals so compatible Zebra and Zakura nodes
  calculate the same subsidy. Existing custom NU7 chains need coordinated deployment
  and a reset or explicit migration if they used the previous payout rule
  ([#1591](https://github.com/zakura-core/zakura/pull/1591)).
- Restored `NODE_NETWORK` advertising for pruned nodes so peers can discover,
  reconnect to, and download recent blocks from them. Pruned nodes additionally
  advertise an experimental `NODE_PRUNED` flag. While an updated node is still
  syncing, it downloads blocks from peers without the flag and waits for one of
  them when they are all busy. It asks a pruned peer only when it is connected
  to no such peer, or when those peers leave block requests unanswered. It
  sends `getblocks` to peers without the flag too, because pruned peers leave
  a `getblocks` for deleted blocks unanswered. Near
  the network tip it treats pruned peers like any other peer. `getnetworkinfo`
  now reports the node's actual
  `localservices`, including these flags
  ([#2382](https://github.com/zakura-core/zakura/pull/2382)).
- Cancel spawned legacy handshakes when their caller is dropped, so a connection
  timeout releases the stream and connection reservation immediately
  ([#2396](https://github.com/zakura-core/zakura/pull/2396)).
- A restarted node now dials the peers in its legacy peer cache when every seed
  DNS lookup fails, instead of retrying DNS forever without connecting
  ([#2399](https://github.com/zakura-core/zakura/pull/2399)).
- The legacy peer cache now keeps only peers that responded to this node in
  the last 3 hours, not addresses learned from gossip, so a restart spends its
  first connection attempts on peers that recently accepted a connection
  ([#2404](https://github.com/zakura-core/zakura/pull/2404)).
- Restored the published consensus crate's Halo2 error type and conversion,
  preserving compatibility with its current stable release
  ([#2413](https://github.com/zakura-core/zakura/pull/2413)).
- Read gossip trace peer names from `network.zakura.trace_peer_names` instead
  of an environment variable that could prevent the node from starting. The
  fleet installer writes the mapping and removes the obsolete environment
  override after verifying the configuration
  ([#2474](https://github.com/zakura-core/zakura/pull/2474)).

### Security

- A legacy peer's `getblocks` reply to a `FindBlocks` request now keeps at
  most 500 block hashes, the most `zakurad` and zcashd serve, so one peer can
  no longer make the syncer process up to 50,000 hashes per response
  ([#2437](https://github.com/zakura-core/zakura/pull/2437)).

## [1.8.7] - 2026-11-12

### Added

- The indexer gRPC API has a `GetTransaction` method that returns a transaction's raw bytes
  ([#2316](https://github.com/zakura-core/zakura/pull/2316)).
- Added an opt-in warm-up for new legacy P2P connections. When
  `network.tcp_warmup.enabled` is set, the node sends each new peer a few
  padded `ping` messages so the connection's TCP send window reaches full
  block size before a block needs it. Settings live in `[network.tcp_warmup]`
  and in `ZAKURA_NETWORK__TCP_WARMUP__*` environment variables. Warm-up needs
  `net.ipv4.tcp_slow_start_after_idle = 0`
  ([#2371](https://github.com/zakura-core/zakura/pull/2371)).

### Changed

- Relayed blocks are now advertised in measured round-trip-time order, like
  locally mined blocks, prioritizing peers with shorter measured round trips.
  After excluding peers that already announced the block, every fourth selected
  recipient goes to a random remaining peer
  ([#2103](https://github.com/zakura-core/zakura/pull/2103)).
- Peers that announced a block to us are no longer advertised that block unless
  a broadcast still tracks their upload, or the connection already delivered that
  advert. This avoids redundant inventory. The new
  `peer.block_gossip.advert_skipped` counter reports the skips
  ([#2103](https://github.com/zakura-core/zakura/pull/2103)).
- A peer requesting a block withdraws its earlier announcement of that block.
  Echoed announcements cannot hide an unfinished upload's failure from a
  committed mined-block broadcast, preserving its fallback
  ([#2103](https://github.com/zakura-core/zakura/pull/2103)).
- Each legacy connection remembers recent block announcements in two generations
  that rotate on a timer or when the newer one fills, holding at most 512 hashes
  each. Recording an announcement costs the same whether the inventory message
  carries one hash or the maximum 50,000, so a peer cannot make the connection
  spend time proportional to both the message and the retained entries
  ([#2103](https://github.com/zakura-core/zakura/pull/2103)).
- Skipping peers that announced a block no longer hides failures or authorization
  revocations from other recipients. A broadcast still succeeds without sending
  inventory when every peer already announced the block
  ([#2103](https://github.com/zakura-core/zakura/pull/2103)).
- Large RPC responses, such as a full `getblocktemplate` answer or a raw block,
  are encoded with less work: hex payloads are written without being searched
  for characters to escape, and a successful response to a client that does not
  use JSON-RPC 2.0 is no longer parsed and written a second time. The bytes
  sent are unchanged
  ([#2307](https://github.com/zakura-core/zakura/pull/2307)).
- Block and mempool verification no longer computes unused librustzcash transaction ID digests for v5 and later transactions
  ([#2310](https://github.com/zakura-core/zakura/pull/2310)).
- Block and transaction decoding decompresses each Sapling spend's `rk` once instead of twice, cutting block decode time by about 38%
  ([#2311](https://github.com/zakura-core/zakura/pull/2311)).
- Orchard action points are decompressed in batches while decoding blocks and transactions, which is faster on x86-64
  ([#2312](https://github.com/zakura-core/zakura/pull/2312)).
- Sapling value commitment and ephemeral key checks batch their field inversions, speeding up block and mempool verification
  ([#2313](https://github.com/zakura-core/zakura/pull/2313)).
- Verbose `getblock` and `getrawtransaction` responses hex-encode shielded byte fields faster
  ([#2315](https://github.com/zakura-core/zakura/pull/2315)).
- Zakura block-sync peers announce a new chain tip within about a second instead of waiting up to 30 seconds for the next Status
  ([#2321](https://github.com/zakura-core/zakura/pull/2321)).
- Reduced the time and memory used to finalize non-finalized blocks and to index their
  transparent addresses, especially for blocks with many transparent outputs or inputs
  ([#2330](https://github.com/zakura-core/zakura/pull/2330)).
- Run the database format check once when `zakurad` stops, instead of once per
  database instance, and run it after the state's last block commit. On Mainnet,
  the repeated checks made a stop hit the 20 s shutdown timeout, which cut the
  shutdown off. A stop now takes about 10 s
  ([#2331](https://github.com/zakura-core/zakura/pull/2331)).
- Stopped re-reading recent headers from the database when `zakurad` inserts a
  header or commits a block at the chain tip, where it already holds those
  headers in memory. Each of the two steps read about 115 header rows on the
  thread that saves blocks; each now reads one
  ([#2350](https://github.com/zakura-core/zakura/pull/2350)).
- `getblocktemplate` now selects mempool transactions deterministically by
  ancestor-package fee per cost, rescoring descendants as parents are selected
  and skipping any package that does not fit, giving up after 1,000 in a row,
  instead of by weighted random draw
  ([#2367](https://github.com/zakura-core/zakura/pull/2367)).

### Fixed

- Preserve legacy peers' RTT preference across restarts and alternate cached
  listening addresses with shuffled seed peers during startup. Prefer a fresh
  seed when only one startup slot is available, limit saved addresses and startup
  attempts per IP, shuffle peers without measured RTT, and exclude known non-nodes
  ([#2279](https://github.com/zakura-core/zakura/pull/2279)).
- Stop using default Zcash ports to prioritize or reject peers; network identity
  is checked by the P2P protocol
  ([#2279](https://github.com/zakura-core/zakura/pull/2279)).
- Preserved the internal duplicate-spend and duplicate-transaction assertions while
  allowing finalized index entries to be replaced before cleanup.

- Avoided repeatedly scanning block transactions when reconstructing transparent
  outputs for address queries.

- Prevented transparent balance queries from panicking when large transfers between
  queried addresses temporarily exceed the money limit before canceling out.
- Fixed the on-disk backup of recent blocks rewriting a block's file once for
  every extra chain that holds the block. With side chains present, a node
  rewrote hundreds of backup files each time a block arrived
  ([#2344](https://github.com/zakura-core/zakura/pull/2344)).
- Fixed misleading mempool reset logs: a reset no longer logs `activating mempool`
  or `re-verifying mempool transactions after a chain fork`, and the single
  `resetting mempool` line now reports `requeued_transactions`
  ([#2374](https://github.com/zakura-core/zakura/pull/2374)).
- Allowed patch release preparation for the current backwards-compatible node
  additions and behavior changes
  ([#2380](https://github.com/zakura-core/zakura/pull/2380)).

<!-- release-readiness: allow-patch; reason: The release owner approved a patch node release for the current backwards-compatible additions and behavior changes. Library crates retain independent SemVer bumps. -->

### Security

- A v2 node's QUIC transport now caps inbound connections at their
  connection and handshake shares (93 at the defaults) and counts each one
  until it closes, so peers that the node closes right after their TLS
  handshake can't hold extra slots. Discovery keeps its whole outbound
  share when inbound is full, and the dial reserve fits one full 8-address
  record. Startup now refuses a `zakura.bootstrap_peers` identity with
  more dialable addresses than that reserve (8 at the defaults), since its
  dial couldn't start while inbound peers fill the table
  ([#2272](https://github.com/zakura-core/zakura/pull/2272)).
- The indexer gRPC API refuses request messages over 4096 bytes before buffering them, where it
  previously accepted up to 4 MiB
  ([#2354](https://github.com/zakura-core/zakura/pull/2354)).

## [1.8.6] - 2026-11-10

This node release uses an explicitly approved patch-version exception, including
the removals documented below. Published library crates retain their independently
required version bumps ([#2278](https://github.com/zakura-core/zakura/pull/2278)).

### Added

- Added `network.unconditional_peers`, a list of peer IP addresses and CIDR
  ranges that Zakura never scores, bans, or penalizes with mempool cooldowns
  and their disconnects. CIDR entries must have no host bits set. Zakura ignores misbehavior reports
  for these peers, so tip lag, upgrade boundaries, or bugs cannot get your own
  nodes, miners, or sidecars banned. The default is empty
  ([#1231](https://github.com/zakura-core/zakura/pull/1231)).
- Added `rpc.allow_unauthenticated_admin` (disabled by default) to allow
  `invalidateblock`, `reconsiderblock`, and `preciousblock` without cookie
  authentication on the primary RPC listener. Enabling this assumes the
  administrator has correctly configured firewall rules restricting access to
  trusted clients. Browser requests, which carry an `Origin` header, are
  rejected so web pages can't reach these methods
  ([#2088](https://github.com/zakura-core/zakura/pull/2088)).
- Added a `sprout` cargo feature that gates Sprout JoinSplit proof
  verification. It is enabled by default for now. Builds without it refuse
  JoinSplits as a retryable verifier failure, so they stall rather than fork
  on a pre-NU7 block above the last checkpoint
  ([#2149](https://github.com/zakura-core/zakura/pull/2149)).
- Added the `sync.header.peer.lifecycle_refused.total` metric, which counts
  header sync sessions refused because the node fell behind on peer
  connections and disconnections
  ([#2211](https://github.com/zakura-core/zakura/pull/2211)).
- Added three JSONL trace tables that `zakurad` writes when
  `network.zakura.trace_dir` is set: `chain_tip.jsonl`, `mempool.jsonl`, and
  `mining_template.jsonl`. They record each stage from a new best tip to the
  `getblocktemplate` response, with the state writer's queue and commit times.
  The `ts` field in every trace table now counts from one origin per process,
  so rows from different tables can be compared
  ([#2261](https://github.com/zakura-core/zakura/pull/2261)).

### Changed

- Renamed the `[network]` settings `advert_window_min` to `advert_window_full_block` and
  `advert_window_max` to `advert_window_small_block`, so each name says which block size
  it applies to. The old names still load from a config file. Rename the
  `ZAKURA_NETWORK__ADVERT_WINDOW_MIN` and `ZAKURA_NETWORK__ADVERT_WINDOW_MAX`
  environment variables to `ZAKURA_NETWORK__ADVERT_WINDOW_FULL_BLOCK` and
  `ZAKURA_NETWORK__ADVERT_WINDOW_SMALL_BLOCK` too: an old variable plus a regenerated
  config that holds the new name fails startup with a duplicate field error
  ([#2081](https://github.com/zakura-core/zakura/pull/2081)).
- The `sprout` cargo feature now also gates Sprout Ed25519 `joinSplitSig`
  verification, so builds without it contain no Sprout verifier. It remains
  enabled by default
  ([#2167](https://github.com/zakura-core/zakura/pull/2167)).
- `zakura-network`'s `ZakuraNodeRecord::signature` is now `[u8; 64]`
  instead of an `ed25519-zebra` signature. Discovery records and their wire
  format are unchanged
  ([#2170](https://github.com/zakura-core/zakura/pull/2170)).
- `zakura-chain` holds a transaction's `joinSplitPubKey` and `joinSplitSig`
  as plain bytes (`JoinSplitPubKey`, `JoinSplitSig`) and no longer re-exports
  `ed25519-zebra` as `primitives::ed25519`. Their serialized forms are
  unchanged. `zakura-consensus`'s `TransactionError::Ed25519` now carries the
  error message
  ([#2171](https://github.com/zakura-core/zakura/pull/2171)).
- Reduced database reads when finalizing blocks above the checkpoint by reusing
  the spent transparent outputs that contextual validation already resolved
  ([#2188](https://github.com/zakura-core/zakura/pull/2188)).
- `getblock` and `getrawtransaction` with verbosity 0 return finalized blocks
  and transactions from their stored bytes instead of decoding and
  re-serializing them. Responses are unchanged. State request metrics label
  these reads `raw_block` and `any_chain_raw_transaction` instead of `block`
  and `any_chain_transaction`
  ([#2201](https://github.com/zakura-core/zakura/pull/2201)).
- `zakura-state` adds `ReadRequest::RawBlock` and
  `ReadRequest::AnyChainRawTransaction`, answered by `ReadResponse::RawBlock`
  and `ReadResponse::RawTransaction`. Code that matches every `ReadRequest` or
  `ReadResponse` variant must handle them
  ([#2201](https://github.com/zakura-core/zakura/pull/2201)).
- The indexer gRPC `GetBlock` method and the `hex` field of verbose
  `getrawtransaction` return finalized blocks and transactions from their
  stored bytes instead of re-serializing them. Responses are unchanged
  ([#2205](https://github.com/zakura-core/zakura/pull/2205)).
- `zakura-state`'s `ReadResponse::AnyChainTransaction` also carries the
  transaction's consensus serialization, and `zakura-rpc` adds
  `BlockAndHash::from_serialized` and
  `TransactionObject::from_serialized_transaction`
  ([#2205](https://github.com/zakura-core/zakura/pull/2205)).
- The RPC retry queue checks whether queued transactions were mined with one
  transaction index lookup per transaction, instead of reading and decoding
  each transaction after every block. A queued transaction whose transaction
  ID was mined with different authorizing data is now removed instead of
  being retried until it expires. State request metrics label these reads
  `mined_transaction_ids` instead of `transaction`
  ([#2206](https://github.com/zakura-core/zakura/pull/2206)).
- `zakura-state` adds `ReadRequest::MinedTransactionIds`, answered by
  `ReadResponse::MinedTransactionIds`. Code that matches every `ReadRequest`
  or `ReadResponse` variant must handle them
  ([#2206](https://github.com/zakura-core/zakura/pull/2206)).
- RPC methods encode and decode block and transaction hex with a SIMD codec.
  Per 2 MB block, `getblocktemplate` transaction encoding drops from about
  7 ms to 2 ms and `submitblock` decoding from about 2 ms to 0.6 ms on x86-64.
  Responses and accepted inputs are unchanged
  ([#2207](https://github.com/zakura-core/zakura/pull/2207)).
- The RPC server parses a plain JSON-RPC 2.0 request body once instead of
  twice, which saves about 0.7 ms per 2 MB block in `submitblock` on x86-64.
  Requests and responses are unchanged
  ([#2210](https://github.com/zakura-core/zakura/pull/2210)).
- `zakura-network`: `HeaderSyncStartup::new` now takes the node's admitted
  connection count as a required argument instead of defaulting it to 92,
  since that count now sizes the header sync lifecycle queue
  ([#2211](https://github.com/zakura-core/zakura/pull/2211)).
- The RPC server also parses `submitblock` calls with a work ID, and calls
  from JSON-RPC 1.0 and bitcoind-style clients, once instead of re-encoding
  them, which saves about 3.6 ms per 2 MB block on x86-64. Requests and
  responses are unchanged
  ([#2219](https://github.com/zakura-core/zakura/pull/2219)).
- Transaction gossip no longer waits for every peer in a broadcast to finish
  before sending the next batch, so one slow peer can't delay transaction
  propagation by up to 6 seconds per hop. The gossip task now also times out
  while waiting for the network to be ready, and keeps the waiting transaction
  IDs pending until it can send them
  ([#2220](https://github.com/zakura-core/zakura/pull/2220)).
- Block announcements now reach peers outside the initial group after one
  500 ms delay instead of immediately. `advert_delay` replaces
  `advert_delay_min` and `advert_delay_max`; configs with the old names still
  load, using `advert_delay_max` as the delay and ignoring `advert_delay_min`
  ([#2237](https://github.com/zakura-core/zakura/pull/2237)).
- Updated Common to 5.4.0, bringing faster proof verification, point
  decompression, and Orchard bundle decoding
  ([#2274](https://github.com/zakura-core/zakura/pull/2274)).

### Removed

- `zakura-chain` no longer defines the unused Sprout types
  `sprout::keys::PayingKey` and `sprout::commitment::CommitmentRandomness`
  ([#2200](https://github.com/zakura-core/zakura/pull/2200)).
- Removed the `audit-historical-treestates` and `verify-historical-treestates`
  subcommands from default `zakurad` builds. Build with the
  `debug-commands` feature to use them
  ([#2226](https://github.com/zakura-core/zakura/pull/2226)).

### Fixed

- Include native commit ownership and fallback phase in fleet stall alerts when the node exports them ([#1021](https://github.com/zakura-core/zakura/pull/1021)).
- Reduced block-validation time and memory use for output-heavy transparent workloads
  by reusing outputs in retained block records
  ([#2151](https://github.com/zakura-core/zakura/pull/2151)).
- A peer flood that spends header sync's Tokio cooperative budget no longer
  hides ready storage completions or committed-state changes from the run
  loop's per-turn checks. Before, a VCT apply that finished at its hard
  deadline could stay hidden while the loop read the state it published, and
  the deadline check then shut the node down
  ([#2152](https://github.com/zakura-core/zakura/pull/2152)).
- Header sync no longer enforces a deadline before it handles the ready
  completion or VCT repair status that would retire that work. Before, a
  VCT apply that finished at its hard deadline could still shut the node
  down, and a repair supplier could be charged for a request the repair no
  longer needed ([#2178](https://github.com/zakura-core/zakura/pull/2178)).
- Header sync charges a peer for a request it left unanswered when it
  replaces its session. Before, a peer could open a new session just before
  each request timeout and hold a header slot without ever answering
  ([#2182](https://github.com/zakura-core/zakura/pull/2182)).

### Security

- Header sync now keeps at most as many readmission cooldowns as it admits
  header peers, so a stream of fresh identities that each fault can no longer
  grow that state and the reactor work on it without bound
  ([#2131](https://github.com/zakura-core/zakura/pull/2131)).
- Header sync now remembers at most as many `HistoryPruned` backoffs as it
  admits header peers, so peers that keep reconnecting under new identities
  can no longer grow that state and the reactor's scan over it without bound
  ([#2209](https://github.com/zakura-core/zakura/pull/2209)).
- Peers that dial in to a v2 node can now hold at most three quarters of its
  connection and control-handshake slots (69 of 92 and 24 of 32 by default),
  so inbound load can no longer stop the node from dialing peers it picks
  itself ([#2242](https://github.com/zakura-core/zakura/pull/2242)).
- A v2 node now counts each global IPv6 /64 as one host for its per-IP
  connection and handshake limits, so one machine can no longer bypass the
  16-connection cap by using a fresh address from its /64 for each identity.
  IPv4 and non-global IPv6 addresses still count one by one
  ([#2243](https://github.com/zakura-core/zakura/pull/2243)).

## [1.8.5] - 2026-11-07

### Changed

- Relayed blocks are gossiped as soon as they are committed. Previously every tip change
  waited about 1 ms for a possible locally submitted block, which added to each relay hop
  ([#2087](https://github.com/zakura-core/zakura/pull/2087)).
- Require the shared mined-submission registry when constructing node RPC services. Update
  the state, consensus, and RPC crate major versions for the Rust interface changes, and the
  utilities crate dependency version. JSON-RPC methods and stored data formats are unchanged.
- Announce successfully submitted local blocks directly from committed state, including
  side-chain blocks, without waiting for the submitting RPC task to resume
  ([#2093](https://github.com/zakura-core/zakura/pull/2093)).
- Return state services and update receivers in a named `InitializedState` result
  so Rust library callers can select the fields they need.
- Change the Rust `ParentInputs::Unspent` response to retain a bounded subset of
  outputs. Library callers must look up omitted outputs rather than assume the
  map is complete; the state and consensus crates receive major version bumps
  ([#2116](https://github.com/zakura-core/zakura/pull/2116)).
- Skip the duplicate transparent-spend scan for blocks without non-coinbase
  transparent inputs, reusing the existing coinbase-validation pass
  ([#2117](https://github.com/zakura-core/zakura/pull/2117)).
- Updated Common to 5.3.0 to pick up Orchard and Halo 2 verification optimizations
  ([#2133](https://github.com/zakura-core/zakura/pull/2133)).
- Classify the compatible relay, verification, and dependency improvements as a
  patch node release; library crates retain their independent version
  requirements ([#2148](https://github.com/zakura-core/zakura/pull/2148)).

<!-- release-readiness: allow-patch; reason: The v1.8.5 Changed entries are compatible block-relay latency improvements in #2087, #2090, and #2093, a skipped redundant duplicate-spend scan in #2117, and the Common 5.3.0 verification speedups in #2133. Existing node configurations, JSON-RPC methods, stored data formats, and consensus rules are unchanged. The Rust interface changes in #2090, #2093, and #2116 are covered by their crate major bumps; library crates retain their independently required SemVer bumps. -->

### Fixed

- A peer that abandons a request by stopping its response stream now ends the
  request's service call and returns the request's output reservation at once,
  instead of at the first response write
  ([#2064](https://github.com/zakura-core/zakura/pull/2064)).
- Fixed the discovery candidate dialer so that candidates it can't dial, such
  as those on an IP at the per-IP cap or with more addresses than the free
  connection slots, no longer take a round's dial slots from other candidates,
  and so that finished dials no longer start rounds faster than the one-second
  dial interval
  ([#2065](https://github.com/zakura-core/zakura/pull/2065)).
- Discovery now confirms only the record addresses this node authenticated. A
  peer's own `Hello` confirms the record addresses on its connection's remote
  IP, and a dial confirms only the exact address it reached. A record that
  replaces an expired one without a higher sequence starts with no confirmed
  address. A record becomes eligible for peer samples once one of its
  addresses is confirmed. On each IP, the discovery dialer tries the address
  a successful dial reached first, then the record's other confirmed
  addresses ([#2066](https://github.com/zakura-core/zakura/pull/2066)).
- Replaced rolling block-advertisement windows with one size-dependent delay.
  Peers outside the initial group no longer wait for other peers to request or
  finish uploading a block. Restored the initial-group defaults to 32/64 peers
  and preserved explicitly configured bounds. New `advert_delay_min` and
  `advert_delay_max` settings default to zero, so all peers receive announcements
  immediately by default, including for blocks larger than 100 KiB
  ([#2082](https://github.com/zakura-core/zakura/pull/2082)).
- Notify block-upload tracking when a connection fails, before closing its writer.
  Retry failed announcement snapshots when replacement peers arrive, without
  restarting the announcement delay. Retain bounded recent-success history so
  timeout fallbacks can skip peers whose earlier announcement succeeded.
- Complete singleton block and transaction fetches over Zakura compatibility
  streams as soon as the item or missing-item record arrives, without waiting
  for the peer to finish the response stream
  ([#2086](https://github.com/zakura-core/zakura/pull/2086)).
- Coordinate mining broadcasts with state admission, so a peer's committed copy is relayed
  promptly even while the same local submission is still verifying. Admitted local submissions
  suppress ordinary committed-tip gossip for at most 90 seconds from their first deferral,
  including across tip changes, while retaining verification capacity. This bound covers
  submission coordination, not network delivery
  ([#2090](https://github.com/zakura-core/zakura/pull/2090)).
- Suppress delayed optimistic block announcements after state commits the submission,
  while preserving committed-broadcast retries.
- A peer that header sync faulted becomes eligible for a header session again
  as soon as its readmission cooldown ends. Previously the node could keep
  refusing its sessions for up to about another cooldown. On an inbound
  connection the peer still has to re-offer the session, which a Zakura peer
  does within a few seconds
  ([#2104](https://github.com/zakura-core/zakura/pull/2104)).
- Reduced block-processing overhead for indexed transparent addresses with long
  retained payment histories by sharing unchanged groups of output heights
  ([#2112](https://github.com/zakura-core/zakura/pull/2112)).
- Avoid repeating every parent-output lookup when transparent scripts cross the
  retention budget, keeping the existing limit on retained script bytes
  ([#2116](https://github.com/zakura-core/zakura/pull/2116)).
- Reject blocks whose transactions spend the same transparent output before
  performing parent-output reads and expensive transaction verification
  ([#2117](https://github.com/zakura-core/zakura/pull/2117)).

## [1.8.4] - 2026-11-06

### Added

- Added an optional loopback-only raw trace endpoint. `GET /traces` lists the
  JSONL trace tables, and `GET /traces/<table>` streams one table with standard
  HTTP byte ranges and an `ETag`, so collectors can follow a growing table with
  `If-Range`. It is disabled by default and requires `trace_dir`
  ([#2072](https://github.com/zakura-core/zakura/pull/2072)).

### Changed

- Verifying a block computes each v5 and v6 transaction's ID and authorizing-data
  digest once, and reuses them for transaction verification and the block's
  authorizing-data commitment check, instead of recomputing the digests
  ([#2022](https://github.com/zakura-core/zakura/pull/2022)).
- Reduced block and transaction-expiry cleanup work by removing known mempool
  transaction IDs without rescanning the pool
  ([#2048](https://github.com/zakura-core/zakura/pull/2048)).
- Raised the minimum fee recommendation from `getstandardfee` to 1,000
  zatoshis per logical action
  ([#2060](https://github.com/zakura-core/zakura/pull/2060)).
- Classify the compatible performance improvements and fee recommendation
  increase as a patch node release; library crates retain their independent
  version requirements ([#2074](https://github.com/zakura-core/zakura/pull/2074)).
- Raised the default `advert_window_min` and `advert_window_max` from 32 and 64
  to 1000, so every block is advertised to up to 1000 peers at once. Relayed
  blocks previously reached the last peers 9 to 12 s late in 3 s waves. Config
  files that still hold the previous defaults, such as files made by
  `zakurad generate`, now load as the new defaults. Other configured values are
  kept ([#2078](https://github.com/zakura-core/zakura/pull/2078)).
- Reduced how long the legacy block advertiser waits for a peer to request an
  advertised block from 3 s to 2 s, so peers that already have the block hold
  up new-block fan-out for less time
  ([#2079](https://github.com/zakura-core/zakura/pull/2079)).

<!-- release-readiness: allow-patch; reason: The v1.8.4 Changed entries are compatible performance improvements in #2022 and #2048 and a higher getstandardfee recommendation in #2060 that preserves the RPC shape and the mempool acceptance fee, plus the block advert window and wait tuning in #2078 and #2079, whose configuration fields are unchanged. The only Added entry, #2072, is an opt-in, disabled-by-default trace endpoint. Library crates retain their independently required SemVer bumps. -->

### Fixed

- Fixed header sync re-requesting a VCT repair target from a peer that refused
  it before that peer advertised a new status, and capped such refusals at
  three per peer per repair episode. A peer's repair failures now survive its
  session being replaced, and hold for one readmission cooldown after it
  disconnects ([#2000](https://github.com/zakura-core/zakura/pull/2000)).
- Fixed block sync giving a peer a fresh Status allowance each time it reopened
  the block-sync stream. The connection now keeps its Status pacing across
  stream replacements
  ([#2012](https://github.com/zakura-core/zakura/pull/2012)).
- Fixed block sync advertising free download slots for a peer whose outbound
  queue was full
  ([#2012](https://github.com/zakura-core/zakura/pull/2012)).
- Fixed native discovery authoring an older self-record after a backward clock
  step across a restart, which left peers dialing the node's previous addresses
  until the old record expired. The node now stores its last authored sequence
  beside its identity key, in
  `<identity_dir>/<network>.<node_id>.zakura-discovery-sequence`
  ([#2013](https://github.com/zakura-core/zakura/pull/2013)).
- Fixed a native P2P peer being able to stall its connection for up to 10
  seconds by withholding stream credit while the node reopened one of its
  service sessions. The reopen now runs beside the connection's other work and
  reserves the service only once its streams are open. The connection's first
  session opens also end at once when the node closes the connection
  ([#2014](https://github.com/zakura-core/zakura/pull/2014)).
- Reduced `getblocktemplate` transaction-selection work for large mempools by
  avoiding repeated rebuilds of fee-sampling weights
  ([#2054](https://github.com/zakura-core/zakura/pull/2054)).
- Fixed maintained Zakura redials that credited connection setup time toward
  a healthy connection, and an alternate connection that lifted the ten-minute
  ALPN-mismatch backoff
  ([#2062](https://github.com/zakura-core/zakura/pull/2062)).
- Reduced redundant block and transaction decoding when fetching inventory over
  Zakura compatibility streams
  ([#2057](https://github.com/zakura-core/zakura/pull/2057)).

## [1.8.3] - 2026-11-05

### Added

- The `peer.block_gossip.advert_priority_writes` counter: block announcements
  written ahead of a peer's messages because those had kept the announcement
  waiting ([#2010](https://github.com/zakura-core/zakura/pull/2010)).

### Changed

- Bounded native P2P raw frames and queued frames without another owner per
  connection and stream kind. Each kind has a receive share and an output share
  on every connection. A kind whose local consumers lag behind its share now
  pauses that kind's readers or senders on that connection instead of retaining
  more memory. No budget spans connections, so one peer's traffic cannot pause
  another. Connection teardown now waits, for a bounded time, for its aborted
  stream workers before returning its connection slot. A subscription's
  terminal outcome now queues behind prior data without waiting for queue space
  ([#1620](https://github.com/zakura-core/zakura/pull/1620)).
- Counted native P2P frames that the node has read but still keeps against the
  peer's QUIC receive window, so a peer can't send more while the node holds
  its earlier frames. A connection starts at `quic.receive_window_bytes`, and
  after negotiation its window grows once by the receive share of each stream
  kind it negotiated. `quic.receive_window_bytes` may now be smaller than
  `quic.stream_receive_window_bytes`
  ([#1620](https://github.com/zakura-core/zakura/pull/1620)).
- Charged each native stream kind's receive share against
  `[network.zakura] peer_memory_budget_bytes`, so a connection costs 144 MiB at
  the default windows instead of 64 MiB. The default budget rises from 8 GiB
  to 18,112 MiB and still admits 92 connections. A generated config that stores
  `peer_memory_budget_bytes = 8589934592` now admits 23 connections; raise the
  value or delete the line to use the default
  ([#1620](https://github.com/zakura-core/zakura/pull/1620)).
- Refused a `[network.zakura.quic] stream_receive_window_bytes` below one
  block-sync frame (3 MiB plus its header) at config load, when the node runs
  native P2P. Each stream kind receives at most one stream window
  ([#1620](https://github.com/zakura-core/zakura/pull/1620)).
- Bounded connection teardown's wait for its stream workers to one deadline,
  however many workers end during it. A request stream's response write now
  also ends when its connection closes. A peer that reads responses slowly
  can no longer hold its connection slot after the connection ends
  ([#1620](https://github.com/zakura-core/zakura/pull/1620)).
- Returned an error from native endpoint startup, instead of panicking, when a
  stream kind's receive or output share can't hold that kind's largest frame.
  The check covers custom services' streams and configs built in code, and it
  runs before the endpoint binds its QUIC socket
  ([#1620](https://github.com/zakura-core/zakura/pull/1620)).
- Keep a configured `zakura.block_sync.max_inflight_block_bytes` above one worst-case block (about 2 MB). The node used to raise any value up to 32 MiB to just above 32 MiB ([#1626](https://github.com/zakura-core/zakura/pull/1626)).
- Cap each peer's block-sync byte congestion window at `zakura.block_sync.bbr_max_cwnd_bytes`, 32 MiB by default, so the window never grants more than the block work queue admits. A peer at 1 Gbps and 250 ms still gets its full rate ([#1630](https://github.com/zakura-core/zakura/pull/1630)).
- Cap the block-request bytes one peer session may have outstanding at 32 MiB plus the floor bypass. The new `zakura.block_sync.bbr_max_cwnd_bytes` setting sets the cap ([#1864](https://github.com/zakura-core/zakura/pull/1864)).
- Limit admitted blocking state reads across service clones.
  Keep admission until cancelled jobs finish and reserve capacity for chain-tip reads
  ([#1868](https://github.com/zakura-core/zakura/pull/1868)).
- Add one Tokio blocking thread per admitted state read to Tokio's default 512, so
  saturated reads no longer delay other blocking work.
- Reserve the decoded bound of a disk read's recorded size before reading it, then
  settle to the measured result and keep the charge through the last result handle.
  Blocks, standalone transactions, headers and serialized blocks share one retained
  byte budget. Report capacity refusal separately from missing data. Reserve
  separate result capacity for chain-tip publication.
- Startup migrations, rollback, format checks and offline tools read without
  network read admission.
- Add `read_result_byte_limit`. When unset, `zakurad` derives it from the inbound
  peer limit times the blocks one `getdata` request can hold, clamped to
  `network.zakura.peer_memory_budget_bytes` (8 GiB by default).
- Legacy `getdata` answers each block read refused for capacity with `notfound`.
  `getblockheader` and `getblock` report a refusal as a retryable out-of-memory
  error. The mempool no longer caches a transaction as rejected when the state
  refuses its input lookup.
- Refuse to start when read or verification limits cannot fund their workers, or
  when the effective verification limits exceed the node allowance. Log both
  checked bounds at startup.
- Bound callers waiting for mempool outputs, and remove abandoned output and UTXO
  waiters while the chain tip stalls.
- Bounded legacy TCP and compatibility ingress. Each outbound compatibility
  exchange now funds its serialized frames from a gate its connection owns through
  decode, and TCP decoders reserve at most 64 KiB before a message body arrives.
  Decoded inbound gossip and requests share a byte budget until their handoff to the
  inbound service, and a saturated budget refuses new work. Header responses now keep
  their read admission through the send, and a separate charge covers their copied
  bytes. Decoded TCP `block` and `tx` messages share a node-wide byte budget until the
  connection hands them on. A response to this node's request never refuses, and a
  saturated budget drops an unsolicited transaction.
  The TCP decoder now continues past ignored Bloom and unknown commands to the next
  message, so that message no longer waits for more bytes from the peer. An inbound
  request stream now reserves its response's output from its stream kind's gate
  before the service runs, so a peer that stops reading holds further requests of
  that kind before they execute. The reservation counts each frame's overhead and
  ignores a small frame cap, so a request whose response cannot fit its kind's
  output share is refused before its service runs
  ([#1882](https://github.com/zakura-core/zakura/pull/1882)).
- The derived state read result limit keeps its own 8 GiB ceiling, so the
  larger peer memory budget does not raise it
  ([#1882](https://github.com/zakura-core/zakura/pull/1882)).
- Native P2P now checks its combined resource limits at startup and refuses an
  overflowing bound or an invalid decoded allowance. A new counter reports owner
  counts above their bound
  ([#1884](https://github.com/zakura-core/zakura/pull/1884)).
- The node-wide serving output budget now holds the budget of every session
  that can serve at once, so conformant peers can no longer pause each other's
  block and header serving. Those sessions are the inbound plus outbound peer
  limits, clamped to the admitted connections. At the 92 default connections,
  block sync and header sync can each reserve 5.75 GiB of unsent responses.
  The new `[network.zakura.block_sync] node_serve_output_bytes` and
  `[network.zakura.header_sync] node_serve_output_bytes` settings lower that
  budget ([#1884](https://github.com/zakura-core/zakura/pull/1884)).
- Each native P2P connection's QUIC receive window now grants the handshake
  window plus the receive share of each stream kind it negotiates, sized from
  that reactor's own limits. The default peer memory budget changes from
  18,112 MiB ([#1620](https://github.com/zakura-core/zakura/pull/1620)) to
  15 GiB, so it funds the 92 default connections at those windows. The
  default connection count stays 92
  ([#1884](https://github.com/zakura-core/zakura/pull/1884)).
- Nodes that register custom P2P services through
  `zakurad::node::run_with_services` now charge each custom stream kind's
  receive share to `[network.zakura] peer_memory_budget_bytes`, as the
  connection's QUIC window grants it. At the same budget, such nodes admit
  fewer native connections
  ([#1884](https://github.com/zakura-core/zakura/pull/1884)).
- **Operators with a generated config:** `zakurad generate` wrote
  `peer_memory_budget_bytes = 8589934592` (8 GiB) into the config file. That
  value now admits 43 native connections instead of 92, and a budget of 4 GiB
  or less admits too few for a node that runs native P2P to start. Raise
  `[network.zakura] peer_memory_budget_bytes` to at least 15 GiB, or delete the
  line to use the default
  ([#1884](https://github.com/zakura-core/zakura/pull/1884)).
- Config load now refuses a `[network.zakura.block_sync] bbr_max_cwnd_bytes`
  above about 246 MiB, because the block-sync receive share it derives must
  fit QUIC's 256 MiB stream receive window. Such a config used to fail at bind
  ([#1884](https://github.com/zakura-core/zakura/pull/1884)).
- `[network.zakura.block_sync] max_inflight_block_bytes` is now optional.
  Unset, the node derives it from its block-sync connections and the cwnd cap:
  2,944 MiB at the defaults, down from 6 GiB. Configs that set it keep their
  value ([#1884](https://github.com/zakura-core/zakura/pull/1884)).
- New gauges `zakura.p2p.gate.held_bytes` and `zakura.p2p.gate.bound_bytes`,
  labeled by stream kind and gate, and `zakura.p2p.compat_exchange.held_bytes`
  report the bytes each reactor holds, every 10 seconds
  ([#1884](https://github.com/zakura-core/zakura/pull/1884)).
- Adding a block to the best chain now hashes the note commitment trees at the same time as
  the other chain updates instead of one after the other, which makes accepting blocks
  with shielded notes faster ([#1952](https://github.com/zakura-core/zakura/pull/1952)).
- Sized the state database's RocksDB background flush and compaction pool from
  the available CPU cores (2 to 16 jobs) instead of RocksDB's default of two,
  which removes write stalls during archive-mode initial sync
  ([#1967](https://github.com/zakura-core/zakura/pull/1967)).
- `zakurad` log lines are now plain text. The `tracing.use_color` and
  `tracing.force_use_color` settings now only control the startup
  screen-clear and logo
  ([#1995](https://github.com/zakura-core/zakura/pull/1995)).
- The managed `zcashd` download now trusts the system CA bundle, or the PEM
  bundle named by `SSL_CERT_FILE`, instead of a root list compiled into
  `zakurad`. Hosts that use managed `zcashd` need CA certificates installed,
  for example the `ca-certificates` package
  ([#1995](https://github.com/zakura-core/zakura/pull/1995)).
- The standalone `zakura-prune-state` and `zakura-rollback-state` binaries
  are no longer shipped, including in the Docker image. Use
  `zakurad prune-state` and `zakurad rollback-state`, which take the same
  arguments but start from the loaded `zakura.toml` instead of the default
  state configuration; pass `--cache-dir` to choose the state directory
  explicitly ([#1997](https://github.com/zakura-core/zakura/pull/1997)).

<!-- release-readiness: allow-patch; reason: Release owner chose a patch release. The standalone state tools moved into zakurad subcommands that take the same arguments, and the other additions and behavior changes keep existing configurations working. -->
- Legacy peer connections send each message as soon as it is written, instead
  of waiting for the peer to acknowledge earlier data. Blocks announced over a
  new connection, and small blocks in general, reach peers tens of
  milliseconds sooner ([#2011](https://github.com/zakura-core/zakura/pull/2011)).
- JSON-RPC 2.0 calls with one large string argument, such as `submitblock`, now check that
  argument for quotes and escapes with a vectorized search, which saves about 1.5 ms on a
  1.9 MB block ([#2021](https://github.com/zakura-core/zakura/pull/2021)).
- Compute transaction IDs in parallel when verifying blocks with at least 64
  transactions and multiple hashing workers, reducing hashing time for larger
  blocks while keeping small blocks on the serial path
  ([#2024](https://github.com/zakura-core/zakura/pull/2024)).
- Block verification hands transactions to the transaction verifier without waiting on it
  for each one, which shortens verification of blocks with thousands of transactions
  ([#2025](https://github.com/zakura-core/zakura/pull/2025)).
- Orchard proofs are now verified in batches of up to 128 actions instead of 64, which checks
  a cold 1.9 MB Orchard block about 11% faster
  ([#2035](https://github.com/zakura-core/zakura/pull/2035)).
- Reduced mempool polling work between blocks by checking transaction expiry
  only when the best chain grows
  ([#2044](https://github.com/zakura-core/zakura/pull/2044)).
- Updated Common dependencies to 5.2.0, bringing faster Orchard batch
  verification, RedPallas signing and verification, and multiscalar
  multiplication
  ([#2046](https://github.com/zakura-core/zakura/pull/2046)).
- Reduced mempool TXID lookup work by selecting requested transactions
  directly from the existing index
  ([#2047](https://github.com/zakura-core/zakura/pull/2047)).

### Fixed

- Fixed discovery admission so that a peer's replacement session in the other
  direction no longer exceeds that direction's peer limit. The bug predates this
  PR ([#1621](https://github.com/zakura-core/zakura/pull/1621)).
- Query a reopened block gap first after a block-sync reset or a failed block apply, instead of finishing a stale body-size hint refresh ([#1626](https://github.com/zakura-core/zakura/pull/1626)).
- Restart a persistent body-unavailable alarm for a new supplier on the next block-sync re-query, even when the supplier's status notice was dropped ([#1626](https://github.com/zakura-core/zakura/pull/1626)).
- Stop a rejected block body that races a header-authority refresh from leaving other suppliers suppressed for that body ([#1626](https://github.com/zakura-core/zakura/pull/1626)).
- Grant the block-sync liveness congestion grace once per no-progress episode, so a peer can no longer renew it by briefly draining its outbound queue ([#1630](https://github.com/zakura-core/zakura/pull/1630)).
- Show no free block-sync slots for a peer at its no-progress request cap, so other peers no longer defer the download floor to a peer that refuses work ([#1630](https://github.com/zakura-core/zakura/pull/1630)).
- Preserve block-download capacity through cancellation and request transfer. Close admission and drain accepted block work for at most 30 seconds when accounting fails ([#1864](https://github.com/zakura-core/zakura/pull/1864)).
- Keep a reissued block request funded when a late body for that height's pre-reset hash arrives. The late body previously ended the replacement's reservation, which could stall block sync at that height ([#1864](https://github.com/zakura-core/zakura/pull/1864)).
- Keep native block-sync decoded payloads charged while downstream holders retain them.
  Retry pending block decoding when holders release capacity.
  Limit decoded bytes in the block-sync pipeline by a bound derived from its request budgets,
  without refusing requested bodies or commit-window submissions
  ([#1865](https://github.com/zakura-core/zakura/pull/1865)).
- Keep block-sync peer reports from verification out of the action-channel slot reserved for needed-body queries and body-availability requests.
  A tampering report waits for room beyond that slot instead of taking it
  ([#1865](https://github.com/zakura-core/zakura/pull/1865)).
- Keep a block that failed to apply within the decoded pipeline bound until verifier work that outlives the apply, such as queued script checks, releases it
  ([#1865](https://github.com/zakura-core/zakura/pull/1865)).
- Keep discovery connections open when another service takes ownership while
  discovery waits for pending answers. Prevent discovery from missing exchange
  completion notifications
  ([#1867](https://github.com/zakura-core/zakura/pull/1867)).
- Release discovery dial reservations and transport capacity when a candidate worker is cancelled
  ([#1867](https://github.com/zakura-core/zakura/pull/1867)).
- Keep a discovery query's reservation slot through verification and import of its answer, so a
  slow verification cannot stack further answers. A closing discovery-only connection now waits, up
  to its deadline, for answers the peer already delivered
  ([#1867](https://github.com/zakura-core/zakura/pull/1867)).
- Stop importing a `Peers` answer whose discovery session was replaced during its verification
  ([#1867](https://github.com/zakura-core/zakura/pull/1867)).
- Credit a discovery dial only for a registration that its own handshake authenticated. A
  registration from another connection no longer scores the attempt or confirms the dialed record,
  so this node no longer shares that record's addresses with other peers. A dial that this node's
  admission limits refuse at registration now pauses discovery dialing instead of backing off the
  peer
  ([#1867](https://github.com/zakura-core/zakura/pull/1867)).
- Hold a closing discovery-only connection, up to its deadline, for a `Hello` in verification, so the
  connection closes with the exchange counted as complete
  ([#1867](https://github.com/zakura-core/zakura/pull/1867)).
- Count in-flight discovery dials against the connection soft cap, so discovered peers no longer
  take the slots reserved for bootstrap peers. The bug predates this PR
  ([#1867](https://github.com/zakura-core/zakura/pull/1867)).
- Keep a connection open when another service takes it while discovery closes a discovery-only
  exchange. Discovery now checks the connection's owners last, with no wait before the close
  ([#1867](https://github.com/zakura-core/zakura/pull/1867)).
- Fixed Zakura-only nodes shutting down at startup with "genesis apply handoff
  failed: illegal sync lifecycle transition" when the header runtime was ready
  before block sync started
  ([#1965](https://github.com/zakura-core/zakura/pull/1965)).
- Fixed header sync letting a peer escape its penalties. Replacing a session no
  longer resets the peer's unproductive-request strikes, and a reconnect within
  one readmission cooldown resumes them. Invalid headers that arrive after their
  request retired still hold back the peer's readmission
  ([#2001](https://github.com/zakura-core/zakura/pull/2001)).
- Fixed block sync crediting a peer's reliability for every late block body.
  A late body now offsets only a timeout that the same session charged for its
  height, and only once
  ([#2002](https://github.com/zakura-core/zakura/pull/2002)).
- A peer that always has a message ready can no longer keep this node's block
  announcement queued on its connection: once its messages have held the
  announcement back for a second, the announcement is written first, so such a peer
  cannot spend a block's announcement
  ([#2010](https://github.com/zakura-core/zakura/pull/2010)).
- Enable runtime-detected SHA-2 acceleration on little-endian ARM64 Linux and
  macOS builds, retaining the software fallback when CPU support is unavailable
  ([#2015](https://github.com/zakura-core/zakura/pull/2015)).
- A `getblocktemplate` long poll sent with an older tip's ID now gets
  coinbase-only work on the new tip right away, instead of waiting for the
  mempool to catch up and building a full template first
  ([#2038](https://github.com/zakura-core/zakura/pull/2038)).

### Security

- The managed `zcashd` download never trusts eMudhra (emSign) root
  certificates, even when the system bundle includes them
  ([#1995](https://github.com/zakura-core/zakura/pull/1995)).

## [1.8.2] - 2026-11-04

### Changed

- Block verification starts shielded transaction checks before transparent ones, shortening verification of mixed blocks
  ([#1922](https://github.com/zakura-core/zakura/pull/1922)).
- JSON-RPC 2.0 calls with one unescaped string argument, such as `submitblock`,
  no longer copy and re-encode parameters before the server reads them
  ([#1957](https://github.com/zakura-core/zakura/pull/1957)).
- Committing a mined block now reuses the chain state the node already built when it validated
  that block's template as a proposal, instead of building it a second time. Cached proposal
  chains are released when their parent leaves the live state, even if proposals stop arriving
  ([#1963](https://github.com/zakura-core/zakura/pull/1963)).
- Updated Common dependencies to 5.1.0, bringing Orchard and Sapling signature
  verification improvements
  ([#1964](https://github.com/zakura-core/zakura/pull/1964)).
- Block verification flushes partial Sapling and Orchard proof batches as soon as the block's shielded transactions have
  queued them, instead of after every transaction has started, so mixed blocks verify their proofs alongside the
  transparent checks ([#1968](https://github.com/zakura-core/zakura/pull/1968)).
- Classify the accumulated compatible performance and dependency improvements as
  a patch release for the node; published libraries retain their independent
  API version requirements ([#1971](https://github.com/zakura-core/zakura/pull/1971)).

<!-- release-readiness: allow-patch; reason: The Changed entries since v1.8.1 are backwards-compatible performance and dependency improvements. Existing node configurations, RPC behavior, and consensus rules remain compatible. Published library API changes are versioned independently. -->

### Security

- Reject mempool transactions with unknown shielded anchors or already-spent
  nullifiers before submitting proof verification to the shared block verifiers
  ([#1962](https://github.com/zakura-core/zakura/pull/1962)).

## [1.8.1] - 2026-11-03

### Changed

- Experimental: legacy block broadcasts adjust their advert window from the
  block's size. Blocks up to 100 KiB use 64 peers. Blocks at or above 1.5 MiB
  use 32 peers. The window decreases linearly between these sizes. New
  `[network]` settings `advert_window_min` (default 32), `advert_window_max`
  (default 64), `advert_window_small_size_bytes` (default 100 KiB), and
  `advert_window_full_size_bytes` (default 1.5 MiB) control these bounds
  ([#1886](https://github.com/zakura-core/zakura/pull/1886)).
- Verifying transparent-only transactions skips a signature hash that only shielded
  data uses ([#1910](https://github.com/zakura-core/zakura/pull/1910)).
- Verifying a block the node has not seen before starts its parallel script checks
  sooner, because each transaction's setup no longer re-hashes the transaction or copies
  the read-state service ([#1916](https://github.com/zakura-core/zakura/pull/1916)).
- Block verification no longer computes ZIP-244 digests when preparing signature hashes for pre-v5 transactions
  ([#1919](https://github.com/zakura-core/zakura/pull/1919)).
- Block verification reads each transparent input from the parent's UTXO set once,
  instead of looking it up again for each transaction. Blocks with hundreds of
  transparent inputs verify about 10 to 20 percent faster
  ([#1937](https://github.com/zakura-core/zakura/pull/1937)).
- Halo2 verifying keys are built in the background at startup, so the first
  Orchard or Ironwood block after a restart no longer waits about 75 ms for them
  ([#1937](https://github.com/zakura-core/zakura/pull/1937)).
- `zakura_state::ParentInputs` has a new `Unspent` variant and is no longer `Copy`,
  and `zakura_consensus::transaction::Request::Block` has a new `parent_utxos` field
  ([#1937](https://github.com/zakura-core/zakura/pull/1937)).
- Committing a block no longer copies the earlier transparent outputs of each address
  it pays, which makes accepting blocks faster for mining and busy addresses
  ([#1946](https://github.com/zakura-core/zakura/pull/1946)).
- Pruned nodes that skip the transparent address indexes no longer maintain them for
  recent, non-finalized blocks either, which makes accepting blocks cheaper on those nodes
  ([#1947](https://github.com/zakura-core/zakura/pull/1947)).

<!-- release-readiness: allow-patch; reason: The new [network] advert-window settings are optional with defaults, so existing configs keep working. All other Changed entries are backwards-compatible performance improvements with no RPC or consensus rule change. -->

### Fixed

- Block downloads triggered by a block advertisement now prefer an advertising
  peer whose legacy connection can send the request immediately, rather than a
  peer whose connection is still awaiting an unrelated transaction response
  ([#1876](https://github.com/zakura-core/zakura/pull/1876)).

## [1.8.0] - 2026-11-02

### Added

- Added an `indexer-rpc` cargo feature that controls whether the indexer gRPC
  server is compiled into `zakurad`. It is enabled by default, so default and
  release builds still serve the indexer when `rpc.indexer_listen_addr` is set.
  A build without the feature drops the gRPC dependencies, and refuses to start
  if `rpc.indexer_listen_addr` is configured
  ([#1729](https://github.com/zakura-core/zakura/pull/1729)).
- Added five block-sync byte gauges: `sync.block.applying.buffered_bytes`,
  `sync.block.sequencer_input.queued_bytes`,
  `sync.block.submission.in_flight_bytes`,
  `sync.block.work.reserved_above_floor_bytes`, and
  `sync.block.work.reserved_bytes`. The above-floor gauge reports the value the
  latest block-request admission read; the others follow their owners' values
  ([#1736](https://github.com/zakura-core/zakura/pull/1736)).
- `getpeerinfo` reports each peer's `startingheight`, the best chain height it
  advertised when it connected, as zcashd does
  ([#1875](https://github.com/zakura-core/zakura/pull/1875)).

### Changed

- Updated the Common cryptography libraries to `5.0.0-rc.2` and aligned
  transparent script parsing with Common’s `zakura-zcash-script` crate
  ([#1897](https://github.com/zakura-core/zakura/pull/1897)).
- The Prometheus metrics endpoint is now built into `zakurad` instead of using
  `metrics-exporter-prometheus`. Metric names and the output format are unchanged.
  Histogram quantiles now use every sample from the last minute, within 0.1%, so some
  values change: the previous exporter left out samples from before a histogram's first
  scrape, and lost accuracy for samples spanning more than a factor of about 700
  ([#1559](https://github.com/zakura-core/zakura/pull/1559)).
- The `tracing.filter` setting now applies only `level`, `target` and
  `target=level` directives. `zakurad` prints a warning and ignores span and
  field directives such as `[span{field=value}]=trace`, which it previously
  applied ([#1634](https://github.com/zakura-core/zakura/pull/1634)).
- `zakurad` no longer forwards records from the `log` crate into its logs, so
  internal `rustls` TLS log messages are no longer shown. TLS handshake
  failures on the RPC listener are still logged
  ([#1698](https://github.com/zakura-core/zakura/pull/1698)).
- Zakura P2P trace `closed.neutral` rows now split the `ordered_read_error`
  and `request_read_error` reasons into `ordered_read_*` and `request_read_*`
  reasons ending in `_rejected`, `_timeout`, or `_transport`. Only the
  `_rejected` reasons mean the peer broke the protocol. Ordered-stream
  oversize and rate-limit closes now always report `ordered_oversize` and
  `ordered_rate_limited`
  ([#1707](https://github.com/zakura-core/zakura/pull/1707)).
- `zakurad` builds its bundled RocksDB without the features it doesn't use,
  such as SST file ingestion, remote compaction, and tracing, again, with
  `zakura-rocksdb` 0.24.4. This leaves out more than 500 KB of code and
  shortens clean builds. RocksDB's behavior for Zakura and the on-disk
  database format are unchanged. The release build no longer fails to link
  with GCC 16, which is why the trimmed build was turned off in 1.7.0
  ([#1728](https://github.com/zakura-core/zakura/pull/1728)).
- Building `zakurad` no longer needs libclang: the RocksDB bindings are no
  longer generated with bindgen at build time
  ([#1728](https://github.com/zakura-core/zakura/pull/1728)).
- `sync.block.budget.reserved_bytes` and `sync.block.reorder.buffered_bytes`
  now change whenever their owners change them, instead of at each block-sync
  reactor metrics publication
  ([#1736](https://github.com/zakura-core/zakura/pull/1736)).
- Reduced transaction memory use by moving Sprout, Sapling, and Orchard bundles
  out of every transaction's inline storage
  ([#1795](https://github.com/zakura-core/zakura/pull/1795)).
- On x86-64, `zakurad` exits at startup with an error naming the missing
  extensions when it was built to use the BMI2 and ADX Pasta field assembly
  and the CPU lacks them, instead of crashing with an illegal instruction
  ([#1869](https://github.com/zakura-core/zakura/pull/1869)).
- Release binaries and Docker images no longer force the `portable` feature.
  They still use portable Pasta arithmetic and run on any x86-64 CPU
  ([#1869](https://github.com/zakura-core/zakura/pull/1869)).
- Enable BMI2/ADX Pasta assembly in default node and release builds, without
  global CPU compiler flags or per-operation runtime CPU detection. Default
  x86-64 binaries now require both CPU extensions and check compatibility at
  startup, including in the standalone rollback utility. Build with
  `--features portable` for older x86-64 CPUs
  ([#1893](https://github.com/zakura-core/zakura/pull/1893)).
- Committing a block no longer opens INFO tracing spans for each transaction, which made
  large blocks slower to accept. At INFO, logs from inside block commits lose the
  per-transaction span names, hashes and indexes; TRACE keeps them
  ([#1894](https://github.com/zakura-core/zakura/pull/1894)).
- Sapling value commitments are now held as bytes through librustzcash
  conversion, following Common's sapling-crypto change; the set of accepted
  `cv` encodings is unchanged, and an invalid one is still rejected by the
  semantic verifier before any proof work
  ([#1907](https://github.com/zakura-core/zakura/pull/1907)).
- Reduced parent-input check latency for blocks with large batches of transparent inputs by overlapping reads ([#1908](https://github.com/zakura-core/zakura/pull/1908)).
- Verifying a block the node has not seen before is faster for blocks with many
  transactions: about a third faster for a 1.9 MB transparent block
  ([#1909](https://github.com/zakura-core/zakura/pull/1909)).
- `getblocktemplate` now reports `-10` (not synced) only when the local chain
  tip's block time is more than 6 hours old. The threshold is now a fixed
  duration rather than a block count, so it no longer shrinks when block
  spacing changes ([#1911](https://github.com/zakura-core/zakura/pull/1911)).
- Require a minimum claimed proof-of-work difficulty for recent Mainnet block
  downloads as a defense-in-depth admission policy
  ([#1915](https://github.com/zakura-core/zakura/pull/1915)).
- Block verification no longer recomputes each transaction's ID when preparing its signature hashes
  ([#1920](https://github.com/zakura-core/zakura/pull/1920)).
- Network upgrade and consensus branch ID lookups no longer rebuild their maps on each call
  ([#1921](https://github.com/zakura-core/zakura/pull/1921)).
- Orchard proof batches are prepared on blocking threads instead of the async worker that admits them
  ([#1924](https://github.com/zakura-core/zakura/pull/1924)).
- Improved Sapling verification throughput and async responsiveness by preparing
  batches on CPU workers
  ([#1934](https://github.com/zakura-core/zakura/pull/1934)).
- Updated Common cryptography libraries to `5.0.0-rc.4` for faster Groth16
  proof and RedDSA signature batch verification
  ([#1939](https://github.com/zakura-core/zakura/pull/1939)).
- Updated Common cryptographic libraries to the final 5.0.0 release, including
  faster Sapling bundle proof parsing and proof verification
  ([#1941](https://github.com/zakura-core/zakura/pull/1941)).

### Fixed

- Accept compatible peers on custom testnets using the active upgrade's protocol version
  ([#1590](https://github.com/zakura-core/zakura/pull/1590)).
- Fixed histogram quantiles losing recent samples when concurrent writers record
  across a metrics window boundary, and restored the metrics endpoint's `/health`
  response to `OK`
  ([#1655](https://github.com/zakura-core/zakura/pull/1655)).
- Checkpoint sync now recovers retained VCT root pairs at the blocked commit boundary
  before waiting for more headers. Missing-successor waits process header changes
  without polling ([#1660](https://github.com/zakura-core/zakura/pull/1660)).
- Fixed a discovery race where a node could wait out the 2 s initial-exchange
  timeout after a peer had already answered, which closed discovery-only
  connections as timed out
  ([#1673](https://github.com/zakura-core/zakura/pull/1673)).
- Fixed managed zcashd sidecar sync stalls after out-of-order block announcements by pinning zcashd v1.3.1 ([#1689](https://github.com/zakura-core/zakura/pull/1689)).
- Fixed `z_gettreestate` on nodes in pruned storage mode, so that it returns
  the note commitment tree state for heights below the prune height
  ([#1725](https://github.com/zakura-core/zakura/pull/1725)).
- Block sync no longer lets a reset or a failed parent free room under its
  512 MiB decoded submission target while the detached bodies are still held,
  so repeated resets can't grow decoded block memory past the target
  ([#1802](https://github.com/zakura-core/zakura/pull/1802)).
- Fixed a block sync stall where bodies waited for submission after a reset's
  detached submissions completed and freed their slots
  ([#1805](https://github.com/zakura-core/zakura/pull/1805)).
- Fixed a block-sync stall after a reorg when storage committed a block that
  the reorg had replaced
  ([#1808](https://github.com/zakura-core/zakura/pull/1808)).
- Refused stream preludes whose frame cap cannot carry a payload, and kept a
  frame that doesn't fit its stream from closing the whole connection
  ([#1819](https://github.com/zakura-core/zakura/pull/1819)).
- Refused a Zakura control ack that accepts a capability the dialer didn't
  offer ([#1821](https://github.com/zakura-core/zakura/pull/1821)).
- Fixed a block sync stall where a peer with no round-trip sample deferred
  the lowest missing block to peers blocked on a full sequencer queue
  ([#1823](https://github.com/zakura-core/zakura/pull/1823)).
- `sendrawtransaction` and other local mempool submissions no longer wait an
  extra 50 ms per transaction before the verified transaction enters the
  mempool and block templates
  ([#1866](https://github.com/zakura-core/zakura/pull/1866)).
- New blocks are announced to connected peers within milliseconds instead of
  waiting up to several seconds for a pending `getblocks` request to time out
  ([#1871](https://github.com/zakura-core/zakura/pull/1871)).
- Peers now receive an empty inventory reply when the mempool is empty instead
  of waiting for their request to time out, avoiding block relay delays of up to
  6 seconds on links with few connections
  ([#1879](https://github.com/zakura-core/zakura/pull/1879)).
- A new block announced while the node is waiting for a `getblocks` reply on
  the same connection is now downloaded right away, instead of after the
  syncer's whole discovery round, which could take up to 6 seconds
  ([#1881](https://github.com/zakura-core/zakura/pull/1881)).
- A gossiped block that arrives before its parent now immediately requests the
  missing parent, or waits on the parent's existing download, instead of waiting
  for another peer or the next sync round. The request goes to a peer that
  advertised the parent, or otherwise to the peer that sent the block. The block
  must have valid proof of work to start a request
  ([#1873](https://github.com/zakura-core/zakura/pull/1873)).
- A newly mined or received block is announced to peers right away, instead of
  waiting up to several seconds for an earlier block's announcements to
  finish ([#1874](https://github.com/zakura-core/zakura/pull/1874)).
- Smoothed short-term variation in sync progress reporting
  ([#1913](https://github.com/zakura-core/zakura/pull/1913)).
- Keep legacy block announcement peers current while the node is idle, and retry
  announcements against fresh peers when selected connections lose authorization
  ([#1883](https://github.com/zakura-core/zakura/pull/1883)).
- Block verification now reports a block commitment failure, rather than an
  unrelated consensus rule, when an NU5 or later block's body doesn't match its
  header ([#1914](https://github.com/zakura-core/zakura/pull/1914)).
- Exempt historical Mainnet downloads from the work floor only while the committed
  tip is below the fixed height 3,535,411 and the downloaded block claims a height
  at or below it, independently of checkpoint-sync settings. Preserve historical
  full-verification sync, prevent old height claims from bypassing the active floor,
  and reject policy failures before changing sync throttling
  ([#1928](https://github.com/zakura-core/zakura/pull/1928)).
- Corrected Mainnet end of support for the November 3, 2026 release to target
  December 5, 2026. The last supported height is 3,643,309; the next block
  projects to December 5 at 00:00:20 UTC from current Mainnet progress, with
  upgrade warnings starting three days earlier. Enforcement follows block
  height, so the actual halt time is approximate
  ([#1938](https://github.com/zakura-core/zakura/pull/1938)).

### Security

- Block sync caps the decoded block bodies in the sequencer input queue. A peer
  routine keeps its decoded copy in the handoff only while the queue's and the
  apply window's decoded bytes leave room for it under the 512 MiB decoded
  window cap. Otherwise it forwards raw bytes, and the sequencer decodes the
  body when it submits it. A slow verifier can no longer let the queue hold
  hundreds of decoded blocks, and a tip block is still decoded once
  ([#1804](https://github.com/zakura-core/zakura/pull/1804)).

## [1.7.0] - 2026-10-21

### Added

- Added `inherit_activation_heights = true` for configured Testnets, allowing
  forks to override selected activation heights while retaining the public
  Testnet upgrade schedule
  ([#1097](https://github.com/zakura-core/zakura/pull/1097)).
- Added the admin `preciousblock` RPC, which prefers a chain tip over other tips
  with equal work, like Bitcoin Core. A later call overrides an earlier one, and
  the preference is not kept across restarts
  ([#1117](https://github.com/zakura-core/zakura/pull/1117)).
- Added the `getstandardfee` RPC, which returns the recommended fee per
  logical action in zatoshis (Zakura's ZIP 317 marginal fee) and an estimator
  `version`, using the same result shape as Zebra
  ([#1352](https://github.com/zakura-core/zakura/pull/1352)).
- Added a `submitsolution` RPC that lets miners submit a prepared block by
  `workid` and solved header
  ([#754](https://github.com/zakura-core/zakura/pull/754)).
- Added the `[network.zakura.quic]` config section for the native P2P
  transport's socket buffers, congestion control, flow-control windows, timers
  and admission limits. The defaults keep the previous behavior except for two
  admission limits, and an out-of-range value fails at startup and names the
  key
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Added a `quic_conn` JSONL trace table that records each native connection's
  RTT, congestion window, packet loss and MTU every 10 seconds and at close.
  Its `conn` column matches the `conn` column of the other Zakura trace
  tables, and a close row names the cause when this node closed the
  connection ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- With `network.zakura.trace_dir` set, `discovery.jsonl` records a
  `discovery_violation` row for each peer that discovery disconnects. The row
  names the peer, the message type, the reader stage that rejected the frame
  and the error ([#1453](https://github.com/zakura-core/zakura/pull/1453)).
- `zakura-node-services`: `task::spawn_erased` spawns a future as a
  type-erased `task::ErasedFuture`, so tasks with the same output type share
  tokio's per-task code. `zakurad` now uses it for tasks spawned at startup,
  per session, or rarely, reducing generated code
  ([#1505](https://github.com/zakura-core/zakura/pull/1505)).
- `zakura-node-services`: `task::erased` boxes a future as a `task::ErasedFuture`
  for spawners other than `task::spawn_erased`, such as `JoinSet::spawn`.
  `zakura-network`, `zakura-rpc`, `zakura-consensus` and `zakura-state` now
  spawn their startup, per-connection and per-session tasks type-erased,
  reducing generated code
  ([#1519](https://github.com/zakura-core/zakura/pull/1519)).
- `zakura-chain`: `ZcashSerialize::zcash_serialize_into_vec` appends a value
  to an existing `Vec<u8>`. `Block`, `block::Header` and `Transaction` compile
  their `Vec`, size and slice encoders and decoders once in `zakura-chain`, so
  other crates no longer compile their own copies
  ([#1526](https://github.com/zakura-core/zakura/pull/1526)).

### Changed

- Verify transparent scripts with the Rust `zcash_script` interpreter and stop
  building zcashd's C++ script interpreter
  ([#1247](https://github.com/zakura-core/zakura/pull/1247)).

- Stop maintaining transparent address and spender indexes in existing and fresh
  pruned checkpoint-sync databases, retaining validation and mining support.
  Upgrade existing state in place without resyncing, keep existing index rows,
  and preserve the choice across restart and rollback. The database format
  upgrade prevents older binaries from opening incomplete indexes
  ([#1366](https://github.com/zakura-core/zakura/pull/1366)).
- Return an explicit unavailable error for address balance, UTXO, transaction
  history, and transparent spender queries when their indexes are omitted
  ([#1366](https://github.com/zakura-core/zakura/pull/1366)).
- Allow standalone rollback of databases without transparent indexes with
  `zakura-rollback-state --storage-mode pruned`
  ([#1366](https://github.com/zakura-core/zakura/pull/1366)).

- Mining now prefers the valid block that first reached the full-block verifier
  when forks have equal work and no operator `preciousblock` preference applies. Native sync still uses header hash to choose between
  equal-work download paths and serves retained bodies from that branch even
  when the mining tip differs.
  Trusted mirrors preserve the primary's preference when both nodes are upgraded.
  Receipt order is local to a running process, so restored forks use the hash
  fallback after restart
  ([#1084](https://github.com/zakura-core/zakura/pull/1084)).
- The zcashd-compat sync checks, `zakura-watchdog` and
  `deploy/zcashd-compat/sync-check.sh`, now allow a height drift of 30 blocks
  by default instead of 10, the same time at NU7's 25-second spacing
  ([#1229](https://github.com/zakura-core/zakura/pull/1229)).
- A full mempool now evicts the transactions that pay the lowest fee per unit
  of ZIP-401 cost, instead of random transactions. A new transaction must pay
  at least one marginal fee per 10,000 cost more than every transaction it
  evicts, or the mempool rejects it and does not change. Evicted transactions
  can return after the next block
  ([#1233](https://github.com/zakura-core/zakura/pull/1233)).
- Full-mempool admission now selects victims from an ordered index, updating
  only affected groups of at most three transactions instead of rebuilding
  scores for the entire mempool on each attempt. Local benchmarks with 8,000
  transactions measured approximately 8,200–11,000× faster eviction selection
  than the previous heap selector. These measurements cover victim planning
  for a small incoming transaction and exclude downloads, cryptographic
  verification, and committing the eviction
  ([#1233](https://github.com/zakura-core/zakura/pull/1233)).
- The mempool now limits each connected group of unconfirmed transactions
  to three members, including parents, children, and siblings. This permits
  parent-child-grandchild chains while bounding dependency depth to two
  edges and package width to three transactions. A transaction that would
  exceed the limit is rejected without changing the mempool
  ([#1233](https://github.com/zakura-core/zakura/pull/1233)).
- Limited the RPC TLS listener to HTTP/1.1. Its TLS configuration advertises
  no ALPN protocols, so TLS clients already used HTTP/1.1
  ([#1250](https://github.com/zakura-core/zakura/pull/1250)).
- Pace legacy block gossip with at most 32 outstanding advertisements. Hold each slot until the peer's block write completes plus 750 ms, with timeouts for peers that do not request or finish an upload. Release the slot after 3 seconds when a connection other than a configured sidecar cannot write the inventory. Prioritize measured heartbeat RTT for locally mined blocks, sending every fourth advertisement to a random remaining peer, and randomize peer order for relayed blocks. Include configured sidecars within the cap
  ([#1311](https://github.com/zakura-core/zakura/pull/1311)).
- Moved Zcash chain history trees into the owned `zakura_mmr_tree` crate,
  preserving history serialization and node behavior while consolidating integer
  dependencies. The chain library's exposed history version, node, and error types
  now originate from the owned crate
  ([#1312](https://github.com/zakura-core/zakura/pull/1312)).
- Replaced compatibility monitoring and deployment checks with shared Python
  checks. The fleet watchdog reports failures and recoveries to Slack
  ([#1318](https://github.com/zakura-core/zakura/pull/1318)).
- Changed hostname processing to the unicode-rs backend to reduce build
  dependencies. Hostnames using characters added in Unicode 17 are now rejected,
  including their ASCII Punycode spellings
  ([#1319](https://github.com/zakura-core/zakura/pull/1319)).
- `zcashd_source = "embedded"` now downloads the standalone `zcashd`
  executable that the embedded `valargroup/zcashd` release publishes, instead
  of extracting it from the release archive. Zakura verifies its SHA256 before
  making it executable and installing it, and requires HTTPS on every redirect.
  Zakura now hashes a cached executable before reusing it and downloads it
  again if its contents differ. A matching cached executable is reused without
  network access. The release-specific cache path causes existing
  installations to download the embedded release on first use. Legacy
  `zcashd.sha256` files are ignored
  ([#1326](https://github.com/zakura-core/zakura/pull/1326)).
- The embedded zcashd compatibility manifest now uses schema version 2. This
  is a source-incompatible change to the `zakura` library's public Rust API:
  `ZcashdReleaseArtifact` replaces `runtime_archive_url`,
  `runtime_archive_sha256` and `runtime_archive_member_binary_path` with
  `runtime_binary_url` and `runtime_binary_sha256`, and
  `EMBEDDED_MANIFEST_SCHEMA_VERSION` is now `2`. Schema 1 manifests are
  rejected
  ([#1326](https://github.com/zakura-core/zakura/pull/1326)).
- `scripts/resolve-zcashd-compat-manifest.sh` and
  `make compat-zcashd-prepare` now prepare the zcashd-compat Docker build
  context from the standalone executable. They verify it before replacing an
  existing context. `ZCASHD_COMPAT_CONTEXT_DIR` replaces
  `ZCASHD_COMPAT_ARCHIVE_PATH` and `ZCASHD_COMPAT_EXTRACT_DIR`
  ([#1326](https://github.com/zakura-core/zakura/pull/1326)).
- Update the embedded zcashd-compat binary and default split-container image to
  valargroup/zcashd v1.3.0, which supports NU7 and schedules Mainnet NU7 at
  height 3,543,405 to match Zakura. Older sidecars stop following the chain
  when NU7 activates
  ([#1327](https://github.com/zakura-core/zakura/pull/1327),
  [#1596](https://github.com/zakura-core/zakura/pull/1596),
  [#1600](https://github.com/zakura-core/zakura/pull/1600)).
- Reduced mined-block propagation latency by letting legacy and dual-P2P peers
  pull an admitted block while contextual commit continues. Native P2P v2 still
  uses inventory and pull; Zakura does not push full blocks
  ([#754](https://github.com/zakura-core/zakura/pull/754)).
- Repeated `getblocktemplate` polls of unchanged template content now reuse the
  candidate the node already prepared, instead of verifying the same
  transactions again under each new `workid`
  ([#754](https://github.com/zakura-core/zakura/pull/754)).
- `invalidateblock` now fails fast when every block write slot is in use, instead of queueing
  behind in-flight contextual writes ([#930](https://github.com/zakura-core/zakura/pull/930)).

- A mining template parent whose speculative preparation misses its deadline is not speculated on
  again until the chain tip changes. Foreground template recovery and block submission still
  validate normally ([#930](https://github.com/zakura-core/zakura/pull/930)).

- The new `mining.template_preparation.stale_before_dispatch` metric counts queued templates whose
  parent the chain left before any verification started. `mining.template_preparation.cancelled`
  now counts only preparations the node gave up on after dispatching them, and
  `mining.template_preparation.abandoned` is gone: the node no longer observes a preparation's
  answer separately from its computation ([#930](https://github.com/zakura-core/zakura/pull/930)).
- The mempool only bans a peer for a transaction failure that does not depend
  on the node's chain tip. These failures include invalid transaction
  structure, outputs worth more than inputs, invalid Sprout proofs,
  non-canonical proof sizes, spends repeated inside one transaction, expiry
  heights above the maximum, and transparent coinbase spends to transparent
  outputs. For v5 and later transactions, they also include invalid
  signatures, scripts, Sapling and Halo2 proofs, Orchard pool deposits after
  NU6.3, and ZIP 218 shielded limits after NU7, because those transactions
  encode their consensus branch ID. A
  v4 signature hash uses the branch ID of the node's own tip, so v4 signature
  and Sapling failures only start a cooldown.
- Selected failures that previously banned peers now start a cooldown: the mempool
  ignores transactions from the peer's IP for 10 minutes. Each later cooldown
  doubles up to 2 hours and disconnects the peer without banning it. Failures
  already in flight during a cooldown do not count as another strike. These
  failures include v4 signature and Sapling failures, v4 transactions that
  exceed NU7 shielded limits, and Sprout deposits after Canopy. Branch ID
  mismatches, unsupported transaction versions, and expired transactions keep
  their existing no-penalty policy. Transactions that declare a later network
  upgrade than the tip's, unknown branch IDs, lock times, missing inputs, spends and
  anchors in the chain, policy rejections, and transactions that the node
  re-verifies after a chain tip reset start no cooldown. Block verification
  keeps its existing ban policy
  ([#960](https://github.com/zakura-core/zakura/pull/960)).
- The mempool never bans, cools down, or disconnects a zcashd-compat sidecar
  (`zcashd_compat.block_gossip_peer_ips`). A sidecar syncs from the node, so
  its tip trails the node's tip
  ([#960](https://github.com/zakura-core/zakura/pull/960)).
- Added `CapacityBusy` outcomes to the public header-serving APIs. Callers must
  handle the new enum variants. Bumped `zakura-node-services` to 5.0.0,
  `zakura-network` to 10.0.0, and `zakura-state` to 11.0.0, with dependent
  crate updates to keep the published dependency graph consistent.
- Replaced the Iroh library under the native Zakura P2P stack with the
  Zakura-owned `zakura-quic` transport, built on upstream `quinn-proto`. Node
  IDs, key files and bootstrap entries stay the same. The native protocol
  moves from `p2p-v2/2` to `p2p-v2/3`, so this release reaches earlier
  releases only over the legacy Zcash protocol
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed native dialing to offer every supported `p2p-v2/N` protocol version
  in the TLS handshake. Releases that support overlapping versions then
  connect natively across a future protocol break
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed native connection admission to refuse attempts over the per-IP and
  pending-handshake limits before the TLS handshake instead of after it. An
  attempt from an unverified address over the per-IP or pending-handshake
  limit gets a QUIC Retry instead of a refusal, so spoofed sources can't lock
  out real hosts. An
  IP at its connection limit still gets one handshake at a time, so a
  registered peer can redial
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed the native dial timeout to cover the last staggered address attempt
  and the configured QUIC handshake timeout, instead of a fixed 10 seconds
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed native connection admission so a QUIC handshake must finish within
  10 seconds, and a connection attempt from an unverified address gets a QUIC
  Retry once 8 handshakes are in progress. Before, a flood of spoofed packets
  could hold every handshake slot and turn away every honest peer
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed native dialing to wait at least 10 minutes before redialing a peer
  that answers with a different P2P protocol version, even when the peer
  advertises new addresses
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed native discovery so a relayed node record carries a signed extension
  area, and a node skips a relayed record it can't decode instead of
  disconnecting the peer that relayed it. Changed the native control handshake
  to ignore fields a newer release appends. Later releases can then extend
  records and control messages without another protocol break
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed native discovery to verify node-record signatures with the same
  strict Ed25519 key policy as the TLS handshake. A node now rejects a record
  whose key could never authenticate a dial
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed native discovery dialing to start at most one handshake per IP of a
  record, using the first address the record lists for that IP. A successful
  dial now clears dial backoff only for the IP that authenticated
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Changed the transport's log targets from `iroh`, `iroh::magicsock` and
  `iroh_quinn_udp` to `zakura_quic`. Update tracing filters that name the old
  targets ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Upgraded `jsonrpsee` to 0.26 and `tower` to 0.5, which removes `thiserror`
  1.x from the dependency graph. Library crates that expose buffered services,
  the RPC middlewares or `jsonrpsee` types now use the new versions' types.
  JSON-RPC calls keep `zcashd` error codes, including inside batch requests
  ([#1392](https://github.com/zakura-core/zakura/pull/1392)).
- The plain HTTP JSON-RPC listener now closes connections that send no request
  within 30 seconds, and JSON-RPC notifications sent over HTTP now get a `null`
  response body instead of an empty one
  ([#1392](https://github.com/zakura-core/zakura/pull/1392)).
- Refuse to start block sync when its configured session slots cannot fund at least one served
  request per slot, instead of warning and advertising one request
  ([#1395](https://github.com/zakura-core/zakura/pull/1395)).
- Reduced the state writer's work when it validates each new block by reusing
  the header hashes it already computed while reading recent headers
  ([#1398](https://github.com/zakura-core/zakura/pull/1398)).
- Reduced state-service overhead when processing new blocks by sharing unchanged
  note commitment tree and anchor indexes between pending chain snapshots
  ([#1399](https://github.com/zakura-core/zakura/pull/1399)).
- Limited JSON-RPC batch requests to 1,000 entries, counting notifications and
  invalid entries. Larger batches now get a single `-32010` "The batch request
  was too large" error with HTTP status 200, and none of their entries run,
  which bounds the decoded batch memory a client can hold while a call waits.
  Clients that send larger batches need to split them
  ([#1407](https://github.com/zakura-core/zakura/pull/1407)).
- Reduced state-service overhead when processing new blocks by sharing unchanged
  spent-output, nullifier, transaction-location and block-hash indexes between
  pending chain snapshots
  ([#1443](https://github.com/zakura-core/zakura/pull/1443)).
- Native discovery now uses stream version 2 behind capability bit 9. Each
  discovery message has its own frame type and size limit, and nodes no longer
  exchange discovery with peers that only support version 1. Node records,
  service lists, and service summaries have tighter size limits
  ([#1448](https://github.com/zakura-core/zakura/pull/1448)).
- A node record carries at most 8 services. A node that advertises more fails
  to start, and `update_advertised_services` returns an error, instead of
  silently dropping services from its record
  ([#1448](https://github.com/zakura-core/zakura/pull/1448)).
- Panic reports are no longer colored and no longer include a span trace. They
  still end with the diagnostic metadata section. This removes `color-eyre` and
  its backtrace dependencies
  ([#1470](https://github.com/zakura-core/zakura/pull/1470)).
- Switched Zakura native header sync to stream version 9 on capability bit
  10. A node now subscribes to a peer's headers with renewable credit instead
  of sending one `GetHeaders` request per page, and acknowledges only headers
  that state applied. Version 8 and capability bit 5 are retired with no
  compatibility path, so native header sync works only between nodes that run
  version 9. Older peers stay connected for every other stream
  ([#1474](https://github.com/zakura-core/zakura/pull/1474)).
- `zakura-chain`: `ZcashReader::with_limit` now returns a `LimitedReader` guard
  that dereferences to the same `ZcashReader`, instead of a
  `ZcashReader<io::Take<..>>`, so nested decoders are no longer compiled once per
  limit depth ([#1489](https://github.com/zakura-core/zakura/pull/1489)).
- `zakura-chain`: `ZcashDeserialize::zcash_deserialize_from` is now a required
  method, and `ZcashReader::read_value` decodes nested values on the same reader
  instead of wrapping stream input in a new `ZcashReader`. Implementations that
  only provided the streaming `zcash_deserialize` must now implement
  `zcash_deserialize_from`. Nested decoders are no longer compiled once per
  nesting depth, shrinking the `zakurad` binary by about 1.5 MB
  ([#1496](https://github.com/zakura-core/zakura/pull/1496)).
- Selected node-only features of the Common cryptography dependencies so block
  validation and coinbase construction no longer pull in wallet key-derivation
  dependencies ([#1500](https://github.com/zakura-core/zakura/pull/1500)).
- A config section written as a TOML array, such as `rpc = []`, is now rejected
  with the field path instead of loading as that section's defaults
  ([#1501](https://github.com/zakura-core/zakura/pull/1501)).
- Config values under `network`, `network.cache_dir`, the configured-network
  `checkpoints`, and `zcashd_compat.zcashd_extra_args` now accept the same scalar
  conversions as other config fields, and their errors name the offending field.
  Unknown keys next to `network.params` are now rejected instead of ignored, and
  `params` or `regtest` anywhere other than directly inside `network` is rejected
  as before ([#1502](https://github.com/zakura-core/zakura/pull/1502)).
- Reduced the size of release `zakurad` binaries by about 5% by compiling
  them with fewer codegen units
  ([#1520](https://github.com/zakura-core/zakura/pull/1520)).
- `zakura-chain`: `ZcashSerialize::zcash_serialize` and the
  `zcash_serialize_*` helpers now take `writer: &mut W` with
  `W: io::Write + ?Sized`, and implementations pass that writer to nested
  values. Implementations must update their signature, and callers that passed
  an owned writer must pass `&mut writer`. Nested encoders are no longer
  compiled once per nesting depth
  ([#1525](https://github.com/zakura-core/zakura/pull/1525)).
- `zakurad` command-line help and errors are no longer colored, and mistyped
  subcommands no longer suggest a correction. This removes nine dependencies
  from the build ([#1539](https://github.com/zakura-core/zakura/pull/1539)).
- `zakura-node-services`: `rpc_client::RpcRequestClient` now uses hyper instead of
  `reqwest`. Its calls return `http::Response<Bytes>` with the body already read, and
  fail with the new `RpcRequestError`. New `with_basic_auth` and `get` methods send
  authenticated requests and `GET` requests
  ([#1556](https://github.com/zakura-core/zakura/pull/1556)).
- The workspace's RocksDB dependency is now `zakura-rocksdb` 0.24.0, Zakura's
  fork of `rocksdb` 0.24.0, which compiles the bundled RocksDB C++ as a unity
  build to shorten clean builds. RocksDB itself is unchanged, and the on-disk
  database format is unaffected. Crates that use `rocksdb` 0.24 types alongside
  `zakura-state` now need `zakura-rocksdb` instead
  ([#1558](https://github.com/zakura-core/zakura/pull/1558)).
- Schedule NU7 on Mainnet at the ZIP 259 block height 3,543,405 and update the
  Zakura Common libraries to the final `4.0.0` release. ZIP 218 moves the
  Mainnet third halving to height 6,132,390, and the existing NSM calculation
  schedules reissuance at height 8,939,664
  ([#1588](https://github.com/zakura-core/zakura/pull/1588)).
- Extended this release's Mainnet end of support to height 3,640,098, with the
  first unsupported block estimated at December 4, 2026 UTC, superseding the
  November 5 end of support set in the release candidates
  ([#1460](https://github.com/zakura-core/zakura/pull/1460)). Unlike earlier
  releases, which deliberately halted before the expected NU7 activation,
  support now extends past the Mainnet NU7 activation at height 3,543,405,
  which this release follows. Warnings still begin three days before the halt
  ([#1599](https://github.com/zakura-core/zakura/pull/1599)).

### Deprecated

- Deprecated `zakura.block_sync.max_blocks_per_response`. Native block sync now
  always requests one block per `GetBlocks` and serves at most one block per
  `GetBlocks`. Configs that set the key still load, the value is ignored, and a
  warning is logged at startup when it asks for more than one block
  ([#1422](https://github.com/zakura-core/zakura/pull/1422)).

### Removed

- Removed the `comparison-interpreter` feature from `zakurad` and
  `zakura-script`
  ([#1247](https://github.com/zakura-core/zakura/pull/1247)).

- Removed the unused ZIP-401 low-fee eviction penalty and
  `VerifiedUnminedTx::eviction_weight`
  ([#1233](https://github.com/zakura-core/zakura/pull/1233)).
- Removed runtime tracing-filter reload and the `filter-reload` build feature.
  Remove `tracing.endpoint_addr` from configuration and set `tracing.filter`
  before starting the node instead
  ([#1266](https://github.com/zakura-core/zakura/pull/1266)).
- Removed the manual lightwalletd integration-test harness and the
  `lightwalletd-grpc-tests` build feature
  ([#1266](https://github.com/zakura-core/zakura/pull/1266)).
- Removed the optional `flamegraph` Cargo feature and built-in tracing-span
  flamegraph output. Remove `flamegraph` from build feature lists. Existing
  `tracing.flamegraph` configuration entries are accepted and ignored, and omitted
  from generated configs. Use the external CPU profiling workflow for sampled CPU
  flamegraphs
  ([#1306](https://github.com/zakura-core/zakura/pull/1306)).
- Removed the terminal progress display. Legacy `progress-bar`, `howudoin`,
  and `indicatif` build features remain accepted as no-op compatibility flags.
  Existing `tracing.progress_bar` settings are accepted and ignored. They no
  longer redirect logs to a file; use `tracing.log_file` to select a log file
  explicitly ([#1310](https://github.com/zakura-core/zakura/pull/1310)).
- Removed Sentry reporting, the optional `sentry` feature, and the Rust
  `zakura-watchdog`. Local panic diagnostics remain available
  ([#1318](https://github.com/zakura-core/zakura/pull/1318)).
- Removed the `tar` and `flate2` dependencies of `zakurad`, which also removes
  `tar`, `filetime` and `xattr` from the build
  ([#1326](https://github.com/zakura-core/zakura/pull/1326)).
- Coinbase transactions no longer pay unified miner addresses through the
  Orchard pool at pre-NU6.3 heights; such addresses fall back to their Sapling
  or transparent receiver instead. At NU6.3 and later, Orchard receivers are
  still paid through the Ironwood pool. Only custom regtest configurations are
  affected in practice
  ([#1337](https://github.com/zakura-core/zakura/pull/1337)).
- The `mining.prepared_cache.mismatches` and `mining.prepared_cache.work_id_conflicts` metrics,
  which counted work-ID collisions in a cache that is now keyed by candidate content
  ([#930](https://github.com/zakura-core/zakura/pull/930)).
- Removed native block-sync stream version 2 (capability bit 3). Nodes now
  negotiate only regulated version 3, so peers that offer only version 2 no
  longer exchange blocks over native block sync
  ([#1174](https://github.com/zakura-core/zakura/pull/1174)).
- Removed bundled Sapling proving parameters and Sapling miner reward
  construction. Sapling-only mining addresses now return an explicit
  `getblocktemplate` error. Unified mining addresses use their Orchard receiver
  for Ironwood rewards after NU6.3, or their transparent receiver when available.
  Sapling transaction and shielded coinbase validation remains supported
  ([#1341](https://github.com/zakura-core/zakura/pull/1341)).
- Removed QUIC NAT traversal. `[network.zakura] nat_traversal = true` now fails
  at startup; set it to `false` or delete it. With relays off, NAT traversal
  never gave a node new inbound reachability
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Removed the `zakura-quic` `qlog` cargo feature and the
  `[network.zakura.quic] qlog_dir` setting, which release builds already
  rejected. A config that sets `qlog_dir` now fails with an unknown-key error.
  This also drops `qlog` and its dependencies from the build
  ([#1405](https://github.com/zakura-core/zakura/pull/1405)).
- `zakurad` no longer prints a prefilled GitHub issue link in panic and error
  reports. Panic reports still include the diagnostic metadata section
  ([#1406](https://github.com/zakura-core/zakura/pull/1406)).
- Stopped publishing the `zakura-tower-batch-control` and
  `zakura-tower-fallback` crates. Their batch and fallback middleware is now a
  private part of `zakura-consensus`, so the types of the `zakura-consensus`
  batch verifier statics can no longer be named outside that crate; the
  verifiers still work through `tower::Service`
  ([#1423](https://github.com/zakura-core/zakura/pull/1423)).
- Removed the `schemars` dependency and the `JsonSchema` implementations on
  `zakura-chain`, `zakura-network`, and `zakura-rpc` types. The `rpc.discover`
  OpenRPC document is unchanged
  ([#1427](https://github.com/zakura-core/zakura/pull/1427)).
- Removed gRPC server reflection from the indexer endpoint. Tools such as
  `grpcurl` must provide the indexer protobuf schema explicitly
  ([#1469](https://github.com/zakura-core/zakura/pull/1469)).
- Removed the optional `tokio-console` build feature and its async task debugger
  integration from `zakurad`
  ([#1472](https://github.com/zakura-core/zakura/pull/1472)).
- Config durations no longer accept week, month, or year units (`w`, `wk`, `wks`,
  `week`, `weeks`, `M`, `month`, `months`, `y`, `yr`, `yrs`, `year`, `years`).
  A config that uses them now fails to load; write the duration in days or
  smaller units instead. Durations of a month or more are now written in days,
  such as `400days 4h`
  ([#1486](https://github.com/zakura-core/zakura/pull/1486)).
- Removed OpenTelemetry trace export and the optional `opentelemetry` build
  feature. Existing
  `tracing.opentelemetry_endpoint`, `tracing.opentelemetry_service_name`, and
  `tracing.opentelemetry_sample_percent` settings are accepted and ignored, and
  the `OTEL_*` environment variables are no longer read. The Docker
  observability stack no longer includes Jaeger
  ([#1524](https://github.com/zakura-core/zakura/pull/1524),
  [#1531](https://github.com/zakura-core/zakura/pull/1531)).
- Removed systemd-journald logging. The `journald` build feature is still
  accepted but does nothing, and existing `tracing.use_journald` settings are
  accepted and ignored. Generated configs no longer include `use_journald`
  ([#1536](https://github.com/zakura-core/zakura/pull/1536)).

### Fixed

- Keep block verification responsive during concurrent submissions of different
  block bodies sharing a header by indexing receipt identities outside the
  registry lock
  ([#1084](https://github.com/zakura-core/zakura/pull/1084)).
- Repair VCT roots for headers received near the network tip in one request
  instead of one request per block. This speeds up sync when a release raises the
  checkpoint above headers the node already holds
  ([#1208](https://github.com/zakura-core/zakura/pull/1208)).
- zakurad now sends its zcashd-compat sidecar every block it requests. It used
  to stop each response at 1 MB, which stalled a sidecar catching up through
  large blocks until its download timeout
  ([#1242](https://github.com/zakura-core/zakura/pull/1242)).
- Bounded pending RPC TLS handshakes and their duration, bounded open RPC TLS
  connections, closed TLS connections that send no request headers for 30
  seconds, and cancelled TLS connections when the listener stops, preventing
  silent clients from retaining unlimited sockets and tasks
  ([#1250](https://github.com/zakura-core/zakura/pull/1250)).
- Admission under mempool capacity pressure now requires both the incoming
  transaction's own fee rate and its combined rate with all unconfirmed
  ancestors to outbid every eviction victim by the existing increment. This
  prevents protected ancestors from diluting the retained package below the
  victim's rate and stops the fixed-price chain eviction cycle. The additional
  calculation sums at most two ancestors once per attempt; admission with
  spare capacity keeps its existing behavior
  ([#1253](https://github.com/zakura-core/zakura/pull/1253)).
- Drop a legacy peer's `FindBlocks`/`FindHeaders` stall count when the peer leaves the
  peer set, so a reconnect at the same address starts with a fresh count
  ([#1255](https://github.com/zakura-core/zakura/pull/1255)).
- Fixed startup crashes when OpenTelemetry tracing is enabled
  ([#1272](https://github.com/zakura-core/zakura/pull/1272)).
- Normalize OpenTelemetry endpoint paths while preserving queries, ignoring
  fragments, and accepting trailing slashes on existing trace paths
  ([#1273](https://github.com/zakura-core/zakura/pull/1273)).
- Omit OpenTelemetry endpoint URLs from startup status logs and replace the full
  startup configuration dump with selected diagnostics to avoid logging credentials
  ([#1273](https://github.com/zakura-core/zakura/pull/1273)).
- Fixed open-file limit handling to preserve an already usable limit when
  kernel caps are lower and to verify actual capacity after limit errors
  ([#1289](https://github.com/zakura-core/zakura/pull/1289)).
- Avoid startup panics from non-Unicode environment variables: ignore unrelated
  variables and non-Unicode names, and report an error for non-Unicode config
  values ([#1313](https://github.com/zakura-core/zakura/pull/1313)).
- Fixed a zcashd-compat sidecar occasionally staying one block behind zakurad
  until the next block arrived. zakurad no longer asks the sidecar for new block
  hashes or headers unless it advertised more blocks than zakurad has: zcashd
  leaves those requests unanswered, and each one held up the block announcements
  the sidecar follows ([#1331](https://github.com/zakura-core/zakura/pull/1331)).
- Avoid repeated native header discovery requests for peers whose advertised tips
  are at or below the local finalized height
  ([#1344](https://github.com/zakura-core/zakura/pull/1344)).
- Mempool transaction requests by ID no longer return a same-txid variant
  with different signatures or proofs, which made requesting peers
  disconnect an honest node
  ([#1356](https://github.com/zakura-core/zakura/pull/1356)).
- Native legacy requests no longer disconnect a peer that answers a block or
  transaction request with NIL while it is still starting up, or whose
  response stream is reset partway through an item after a write timeout.
  The request falls back to another peer instead
  ([#1361](https://github.com/zakura-core/zakura/pull/1361)).
- The mined-block RPC observes a completed contextual commit before sending an early-relay
  event. A withdrawal waiter retains the rejection revision so a parent change cannot erase an
  unread rejection ([#930](https://github.com/zakura-core/zakura/pull/930)).

- `invalidateblock` no longer disables optimistic mined-block relay until a matching
  `reconsiderblock`. A contextually rejected candidate no longer blocks early relay for its
  siblings either: the server now authorizes early relay per candidate rather than once per
  parent, so several candidates on one parent can each be relayed early, each still gated on
  valid proof of work, an idle block writer, and the relay preflight
  ([#930](https://github.com/zakura-core/zakura/pull/930)).

- Speculative mining template preparation can no longer accumulate verification work. A
  preparation the node stops waiting for, because its deadline passed or the chain tip moved,
  keeps the speculative worker until its computation actually finishes, so at most one speculative
  verification runs at a time. A block or transaction that fails a check now finishes the checks
  it dispatched before reporting the failure, because dropping a check does not stop the batch
  work it already queued. A template whose parent the chain has already left starts no
  verification at all ([#930](https://github.com/zakura-core/zakura/pull/930)).

- A server template that is condemned after its preparation deadline is still withdrawn. The node
  cannot stop a verification it dispatched, so a rejection that arrives late is the only rejection
  it will get; discarding it left miners working on a template the node knew was invalid
  ([#930](https://github.com/zakura-core/zakura/pull/930)).

- A rejection published while `getblocktemplate` was reading the withdrawal state is no longer
  acknowledged unread, so the withdrawal reaches long-polling miners immediately instead of at the
  next poll. A request whose tip went stale can no longer erase the current parent's withdrawals,
  a returned template is re-checked against both the rejection state and the chain tip before it
  is published, and a rejection recorded while the chain has briefly left and returned to a parent
  is no longer dropped ([#930](https://github.com/zakura-core/zakura/pull/930)).

- `mining.preparation.duration_seconds` now measures the whole preparation, including semantic
  transaction verification, rather than only the contextual check at the end. The
  `state.semantic_commit.prequeue_checks.duration_seconds` and
  `state.semantic_commit.queue_and_commit.duration_seconds` histograms again measure mined
  submissions only, instead of mixing in every synced block
  ([#930](https://github.com/zakura-core/zakura/pull/930)).
- Evict auxiliary input instead of refusing transitions when the auxiliary store is
  full. Eviction keeps authenticated input and the next commit's input, removes input
  off the selected path first, then levels the fullest per-header bucket, and never
  evicts headers. VCT repairs reclaim available input slots in a saturated database.
  Bound repair ranges to reclaimable capacity and retain their new roots before reporting
  success. Preserve usable disputed roots when peers supply only body-size hints.
  Replace non-authoritative input in full repair buckets, including
  after restart, and drop new input that a full bucket cannot take without refusing
  its header ([#950](https://github.com/zakura-core/zakura/pull/950)).
- Stop the daemon when the block writer fails, including when read-state clones
  still hold its task handle or shutdown races with the failure
  ([#950](https://github.com/zakura-core/zakura/pull/950)).
- Preserve transaction source attribution across mempool tip resets, so a
  re-verified transaction can still ban its peer.
- When the peer cooldown history reaches capacity, evict the entry whose
  cooldown ends first. Use an expiry index to find it without scanning the
  history.

- Fixed the mempool downloader so that a peer that answers a transaction
  request with a different transaction no longer leaks that request's download
  slot. The mempool now treats the response as a failed download
  ([#960](https://github.com/zakura-core/zakura/pull/960)).
- Notify waiting header-sync peers when serving capacity becomes available
  ([#992](https://github.com/zakura-core/zakura/pull/992)).
- Close header-sync sessions when the outbound queue drops a capacity refusal. Keep capacity waits registered across peer events and release leases from abandoned state acquisitions.
- For the first 40 blocks after each network upgrade activates, the mempool
  starts no peer cooldown for transactions built for the previous upgrade.
  Peers whose tips lag the activation relay these transactions, so they no
  longer get cooldowns or disconnects
  ([#1238](https://github.com/zakura-core/zakura/pull/1238)).
- Stop dialing or caching the ephemeral source endpoints of disconnected inbound legacy peers,
  remove banned IPs from otherwise preserved peer caches, and cap inventory advertisements before collecting them
  ([#1256](https://github.com/zakura-core/zakura/pull/1256)).
- Reset a Zakura block-sync peer's status, range, and RTprop when it replaces its session, so
  a reconnecting peer that withholds `Status` cannot stall the download floor
  ([#1259](https://github.com/zakura-core/zakura/pull/1259)).
- Repair both headers when a VCT boundary check cannot tell which of two auxiliary
  deliveries is wrong, and try every untried delivery pair at that boundary before requesting
  another repair. A supplier that served one corrupt auth-data root can no longer wedge VCT
  checkpoint sync at the preceding height
  ([#1302](https://github.com/zakura-core/zakura/pull/1302)).
- Refund queued datagram capacity when a native connection exits and discard
  late stop-sending codes after its send handle closes
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Require source validation before a native handshake consumes the last per-IP
  slot, including the slot reserved for redialing
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).

- Advertise newly available native block bodies within one second
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Rank block providers by availability at the missing height, so a peer that
  cannot serve that height does not delay recovery
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Bound the header bootstrap wait when the node has no committed blocks
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).

- Return an unavailable-range response when native block-serving queues are
  full, so requesters can retry another provider without waiting for a timeout
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Preserve the selected native header tip when an equal-work fork arrives, so
  body downloads continue until a stronger eligible fork requires a switch
  ([#1381](https://github.com/zakura-core/zakura/pull/1381)).
- Fixed macOS and Windows builds after the native QUIC transport change ([#1387](https://github.com/zakura-core/zakura/pull/1387)).
- Fixed RPC metrics growing without bound when clients call method names the
  node doesn't serve. Those calls are now counted under the `unknown` method
  label instead of adding new metric series
  ([#1407](https://github.com/zakura-core/zakura/pull/1407)).
- `zakurad` utility commands that fail, such as `prune-state`, `rollback-state`
  and `verify-historical-treestates`, no longer exit before their queued log
  lines are written, so their final error message can't be lost. `zakurad` no
  longer depends on the Abscissa application framework. Its command line,
  configuration, output and exit statuses are otherwise unchanged, except that
  `--verbose` no longer logs Abscissa's own "registered component" debug lines
  ([#1419](https://github.com/zakura-core/zakura/pull/1419)).
- Zakura now reserves header-serving capacity for bounded repair requests whether
  the supplier retains or has finalized the target. Both use the same locator
  and paging rules ([#931](https://github.com/zakura-core/zakura/pull/931)).

- Zakura rejects duplicate and full-capacity header requests before reading the
  target path. Reserve admission bounds ancestry work to 4,000 headers and keeps
  ordinary slots available when a reserve lease is active
  ([#931](https://github.com/zakura-core/zakura/pull/931)).

- Zakura serves a header request from the nearest locator ancestor of the target,
  whatever the locator order ([#931](https://github.com/zakura-core/zakura/pull/931)).
- Keep a reconnected Zakura block-sync peer's registry entry and serving state when its previous
  session's disconnect is handled late, so the new session's status and requests stay visible
  ([#1421](https://github.com/zakura-core/zakura/pull/1421)).
- Hand a Zakura header-sync target to another peer's cached status as soon as
  its owner releases it, so an owner that answers Busy cannot hold the target
  and a peer held back at capacity takes the next free slot. Each status starts
  at most one attempt until its peer sends a new one or the header authority
  changes, so failed attempts never repeat in a loop. Ordinary offers deferred
  before sending by local headroom, resource stalls, or metadata repair remain
  available when the blocker clears
  ([#1447](https://github.com/zakura-core/zakura/pull/1447)).
- A node that closes a discovery-only connection after its exchange first
  waits up to 2 seconds for its own answers to the peer's queries to be
  written, so the peer's exchange no longer ends without them
  ([#1453](https://github.com/zakura-core/zakura/pull/1453)).
- Start a Zakura header sync peer's newly advertised tip as soon as the node's
  work with that peer ends without new headers, as after the peer reorganizes,
  times out, or hits a local failure. A tip the peer advertised during that work
  was dropped, so the node waited up to 30 seconds for the peer's next status
  ([#1476](https://github.com/zakura-core/zakura/pull/1476)).
- The `zakura.p2p.reservation.refused` metric with reason `unsolicited` no
  longer counts successful response claims
  ([#1477](https://github.com/zakura-core/zakura/pull/1477)).
- `zakurad` warns at startup when it listens for native peers but advertises no
  discovery address they can dial, for example a wildcard `listen_addr` without
  `network.external_addr`. Peers drop such a node's discovery record
  ([#1477](https://github.com/zakura-core/zakura/pull/1477)).
- Fixed dual-stack nodes stalling for 30 minutes and restarting when legacy fallback waited for a
  native full-verification commit whose parent only fallback could supply. Fallback now takes over
  those commits immediately
  ([#1509](https://github.com/zakura-core/zakura/pull/1509)).
- Bound header locator reads through accepted state-work completion, including
  target eviction, disconnect and caller timeouts
  ([#1510](https://github.com/zakura-core/zakura/pull/1510)).
- Avoid repeated cached header-offer scans when scheduling opportunities are
  unchanged, including changes to irrelevant peer Status metadata, while promptly
  retrying after capacity and ownership changes
  ([#1511](https://github.com/zakura-core/zakura/pull/1511)).
- Capped the decoded memory held by native block sync's submission window at
  512 MiB above the last checkpoint, so blocks that decode much larger than
  their wire size can no longer fill the 401-block window with decoded bodies.
  Checkpoint ranges keep the full window
  ([#1514](https://github.com/zakura-core/zakura/pull/1514)).

### Security

- Bound nested collection allocations by the bytes available in native block
  messages, including when buffered blocks are decoded again.
- Check nested allocation counts against available bytes when decoding legacy
  blocks, transactions, and header collections.
- Updated `rustls` to 0.23.45 so TLS 1.3 handshake messages that should be
  encrypted are no longer accepted in plaintext (RUSTSEC-2026-0285)
  ([#1240](https://github.com/zakura-core/zakura/pull/1240)).
- Ban peers that serve a checkpoint block with forged authorizing data, and request that
  block again from another peer. Retry the forged block's queued descendants without
  restarting the sync round
  ([#1251](https://github.com/zakura-core/zakura/pull/1251)).
- Stop leaking Zakura upgrade dials. A timed-out legacy upgrade now cancels its dial, and an
  upgrade dial stops after six consecutive failures instead of redialing a peer-chosen address
  forever ([#1257](https://github.com/zakura-core/zakura/pull/1257)).
- Bound block, transaction and inventory list decoding in native legacy gossip
  by the bytes available in each message
  ([#1345](https://github.com/zakura-core/zakura/pull/1345)).
- Native legacy gossip now rejects transaction responses whose available or
  missing transaction IDs were not requested, as it already did for blocks
  ([#1348](https://github.com/zakura-core/zakura/pull/1348)).
- Native legacy gossip now rejects block and transaction responses padded
  with bytes after the encoded item
  ([#1348](https://github.com/zakura-core/zakura/pull/1348)).
- Native legacy requests now disconnect a peer whose response proves a
  protocol violation, such as an unrequested block or a malformed payload.
  Previously the peer stayed connected and could be chosen again for
  source-attributed downloads
  ([#1349](https://github.com/zakura-core/zakura/pull/1349)).
- Native legacy requests now try up to three peers, starting from a rotating
  position, so a few peers that answer with nothing can no longer keep
  block and transaction requests from reaching honest peers. A peer that is
  being disconnected is no longer chosen for new requests
  ([#1362](https://github.com/zakura-core/zakura/pull/1362)).
- Bounded the work, memory and in-flight requests a peer can demand from
  GetBlocks serving on native block sync, advertising at most 2,816 in-flight
  requests per peer by default. Block-sync configs with more than 3,633
  inbound plus outbound peer slots are now rejected at startup
  ([#1174](https://github.com/zakura-core/zakura/pull/1174)).
- Updated rustls to 0.23.45, which fixes RUSTSEC-2026-0285
  ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Moved the native transport to `quinn-proto` 0.11.19, which fixes
  GHSA-qfwj, GHSA-hmxj, GHSA-2hv7, GHSA-465w, GHSA-3g6h, GHSA-53rm and
  GHSA-wppq ([#1354](https://github.com/zakura-core/zakura/pull/1354)).
- Native legacy requests now reject `FindBlocks` answers with more than the
  500 hashes a Zakura node sends, before buffering them, and disconnect a
  peer whose answer repeats a hash
  ([#1368](https://github.com/zakura-core/zakura/pull/1368)).
- Native legacy transaction requests now try the next peer after 8 seconds
  from the start of an exchange, or 13 seconds including time queued behind
  other requests to that peer, whichever comes first. This gives a fallback
  peer a chance to answer before a mempool download's deadline, without
  guaranteeing it finishes. A request cancelled while waiting for its turn no
  longer delays later requests
  ([#1369](https://github.com/zakura-core/zakura/pull/1369)).
- Disconnect a block-sync peer that queues more responses than its live requests owe, or that
  sends a body whose transactions do not match its header's Merkle root. Charge block-sync
  admission for the measured decoded size of bodies when it exceeds the calibrated estimate
  ([#1395](https://github.com/zakura-core/zakura/pull/1395)).
- Cap the block-sync stream's inbound queue at 8 frames, so a peer's queued raw block bodies
  stay under about 20 MB per connection however many requests are in flight
  ([#1410](https://github.com/zakura-core/zakura/pull/1410)).
- Discovery verifies a peer's announced node record outside the address book
  lock, with at most a quarter of the CPU cores verifying at once, and skips
  records it already holds. A record with a bad signature now disconnects the
  peer even when it has expired, and the node announces its own record at most
  once every 15 seconds
  ([#1449](https://github.com/zakura-core/zakura/pull/1449)).
- Discovery answers peer-sample requests through the regulated serving path,
  with node-wide limits on concurrent work and queued output. A sample costs
  the same small amount of work whatever the address book size. A peer with
  more than two unanswered sample requests is disconnected. Discovery
  exchanges run every 15 seconds, whatever the configured refresh interval
  ([#1450](https://github.com/zakura-core/zakura/pull/1450)).
- Discovery accepts a peer-sample response only when it answers an
  outstanding request, and only up to the size that request asked for.
  Relayed node records are verified outside the address book lock, with the
  same CPU budget as announced records. A relay that forwards a record with a
  forged signature, a malformed key, or the wrong network or chain is
  disconnected. Each relay can add at most 256 third-party records to the
  address book
  ([#1451](https://github.com/zakura-core/zakura/pull/1451)).
- Discovery answers service-summary requests through the regulated serving
  path, with node-wide limits on concurrent work and queued output. It builds
  only the summaries a request asks for, after output space is reserved, and
  sends exactly one answer per request. A peer with more than two unanswered
  service-summary requests is disconnected
  ([#1452](https://github.com/zakura-core/zakura/pull/1452)).
- Discovery accepts a service-summary response only when it answers an
  outstanding request, and only up to the size and the services that request
  asked for. The discovery reader no longer hands peer header-sync summaries
  to header sync, which ignored them, so a full header-sync queue cannot stall
  it ([#1453](https://github.com/zakura-core/zakura/pull/1453)).
- Disconnect a Zakura header sync peer whose headers fail contextual
  difficulty or time validation, never acknowledge the failed headers, and
  refuse its header sync readmission for `unproductive_peer_cooldown`
  (60 seconds by default). State's rejection of such a branch is now
  attributed to the peer instead of being logged as a local `state_error`.
  Local failures, such as a pruned parent or a stale preparation, keep the
  connection ([#1475](https://github.com/zakura-core/zakura/pull/1475)).
- Capped how much body work native block sync queues ahead. Peers that only
  sent a status could each add a full 32,000-request window to the refill
  target, so 256 of them could raise it to millions of heights, leaving only
  the header lead to bound the queue. The target now stops at the 32,768
  requests the node can have in flight at once, plus one 4,000-height refill
  batch
  ([#1506](https://github.com/zakura-core/zakura/pull/1506)).
- Capped native P2P connections by a new `[network.zakura]
  peer_memory_budget_bytes` setting, 8 GiB by default. Each connection's QUIC
  windows can hold 64 MiB that the node can't reclaim, so 256 connections
  could hold 16 GiB. The budget reserves 256 MiB for each bound socket's
  datagram queue and divides the rest by that cost. The default
  `max_connections` drops from 256 to 124. A larger configured value is lowered at startup with a warning,
  and startup fails when the budget admits fewer than 19 connections on
  Mainnet (16 elsewhere), or fewer than a smaller `max_connections`
  ([#1507](https://github.com/zakura-core/zakura/pull/1507)).
- Capped the QUIC connections a native node holds. Live connections,
  handshakes included, now stay within `peer_memory_budget_bytes`, and a
  closed connection releases its stream buffers and waits out its drain in a
  separate small allowance, so a peer that gets rejected and reconnects can't
  pile up buffers, and its closed connections take no slot from other inbound
  peers. The budget funds the admitted
  connections plus `max_pending_handshakes` of headroom, so the default
  `max_connections` drops from 124 to 92, and a larger configured value is
  lowered at startup. Discovery dials leave room for an inbound connection,
  even when candidates advertise several addresses that never answer.
  The memory budget is checked only when P2P v2 is enabled, so an
  unused undersized budget cannot prevent legacy-only startup
  ([#1508](https://github.com/zakura-core/zakura/pull/1508)).
- Bound header sync reactor time per `Status` under floods. One peer that keeps
  changing its own target can no longer make every message rescan and sort all
  idle offers. Full rescans now run at most 32 times back to back, then once per
  millisecond after the previous rescan ends. The remaining per-`Status` work still grows slightly with the
  number of connected peers, and a tight flood averaged about 2 µs per message
  at 512 sessions
  ([#1512](https://github.com/zakura-core/zakura/pull/1512)).
- Disconnect a header sync peer that sends a page whose headers do not form
  one chain from the page parent, before those headers are prepared
  ([#1530](https://github.com/zakura-core/zakura/pull/1530)).
- Keep header-sync state watches progressing under Status floods and connection churn, bound lifecycle notifications, and avoid rebuilding repair supplier membership on every Status ([#1566](https://github.com/zakura-core/zakura/pull/1566)).
- Reject TLS certificate chains built from the eight compromised eMudhra
  intermediate CA keys when validating the managed zcashd download, by updating
  rustls-webpki to 0.103.16 (which distrusts their public keys) and webpki-roots
  to 1.0.10 (which removes the emSign ECC Root CA - G3 trust anchor)
  ([#1582](https://github.com/zakura-core/zakura/pull/1582)).

## [1.6.0] - 2026-10-01

### Changed

- Disabled Sentry in default node builds and release binaries. To enable Sentry
  reporting, build with `--features sentry` and set `SENTRY_DSN` at runtime
  ([#1216](https://github.com/zakura-core/zakura/pull/1216)).
- Reduced the work spent detecting duplicate inputs and nullifiers during
  transaction verification
  ([#1217](https://github.com/zakura-core/zakura/pull/1217)).
- Lowered Zakura's conventional fee to 400 zatoshis per logical action for
  mempool admission, block template selection, and mempool eviction
  ([#1218](https://github.com/zakura-core/zakura/pull/1218)).
- Raised the block template fee weight ratio cap from 10 to 13
  ([#1218](https://github.com/zakura-core/zakura/pull/1218)).
- Scheduled NU7 on Testnet at block height 4,465,026 and updated the Zakura Common
  libraries to v2.2.0. The existing NSM calculation schedules reissuance at
  height 7,305,222
  ([#1235](https://github.com/zakura-core/zakura/pull/1235)).

### Fixed

- Aligned Mainnet end of support for the October 1 release with approximately
  November 1, 2026 at 00:00 UTC, supporting through height 3,536,467. Guarded
  against extending estimated support to November 2 unless Mainnet NU7 has an
  activation height ([#1234](https://github.com/zakura-core/zakura/pull/1234)).

## [1.5.1] - 2026-09-29

### Added

- Streams can declare message tables. A reader checks each frame's type, flags,
  and length against its stream's table before reading the payload, and
  `Stream::validate_layout` checks a layout's tables when the crate builds
  ([#1116](https://github.com/zakura-core/zakura/pull/1116)).
- Rows with a cadence declare the sender's interval, and `Stream::validate_layout`
  checks receiver bucket sizing. Readers with a message table observe cadence
  exhaustion without disconnecting peers because transport stalls can buffer
  conformant messages. Readers run a service's response precheck before reading
  the payload ([#1139](https://github.com/zakura-core/zakura/pull/1139)).

### Changed

<!-- release-readiness: allow-patch; reason: Maintainer-approved patch maintenance
release for accumulated fixes, performance improvements, NU7 preparation, and the
support-height adjustment. Published library crates are versioned independently. -->
- Reduced checkpoint sync commit work for headers already retained by the header
  chain
  ([#1017](https://github.com/zakura-core/zakura/pull/1017)).
- `Stream::messages` replaces `payload_limits` and `message_types`, and
  `ZakuraHandlerError::RejectedFrame` replaces `InvalidMessageType`
  ([#1116](https://github.com/zakura-core/zakura/pull/1116)).
- `Cadence` gains `send_interval`. This public API change moves `zakura-network` to 9.0.0
  and `zakura-rpc` to 12.0.0. `zakura-consensus` moves to 10.0.0 so packaged
  dependents use the workspace's state and header types
  ([#1139](https://github.com/zakura-core/zakura/pull/1139)).
- From NU7 activation, funding stream recipient addresses rotate once every three
  address-change intervals, following ZIP 218's longer halving interval. No public
  network sets an NU7 height yet, so behavior does not change today
  ([#1145](https://github.com/zakura-core/zakura/pull/1145)).
- Gossiped committed blocks to peers as soon as they reach the best chain, instead of waiting up
  to 7 seconds after the previous block gossip, and reduced the delay between transaction gossip
  batches from 7 seconds to 2 seconds
  ([#1177](https://github.com/zakura-core/zakura/pull/1177)).
- Use zakura-common for Equihash proof verification and optional CPU mining,
  replacing the miner's C backend with a pure Rust solver
  ([#1191](https://github.com/zakura-core/zakura/pull/1191)).
- Updated the estimated release height to 3,498,435, moving Mainnet's last
  supported height from 3,528,681 to 3,532,995 (about 3.74 days later) while
  retaining the 30-day support window and three-day warning lead
  ([#1197](https://github.com/zakura-core/zakura/pull/1197),
  [#1198](https://github.com/zakura-core/zakura/pull/1198)).
- Prepare the ZIP 2008 mainnet FPF/ZCG address rotation for NU7. Deployment requires final confirmation
  ([#1201](https://github.com/zakura-core/zakura/pull/1201)).
- Updated Zakura Common from 2.1.0-rc.0 to 2.1.0. Local x86-64 builds now
  select Pasta assembly from Rust target features; use `-C target-cpu=native`
  on a supported CPU to enable BMI2 and ADX automatically
  ([#1206](https://github.com/zakura-core/zakura/pull/1206)).
- Keep Testnet's minimum-difficulty waiting period at 7.5 minutes after NU7 by
  requiring a gap of more than 18 target spacings
  ([#1209](https://github.com/zakura-core/zakura/pull/1209)).

### Fixed

- Refill the bounded header window before the body backlog drains, publish completed checkpoint-sized prefixes promptly, and resume header work when verified progress returns capacity
  ([#1136](https://github.com/zakura-core/zakura/pull/1136)).
- Let header continuation requests grow when shared credits return instead of keeping the first request's temporary limit
  ([#1136](https://github.com/zakura-core/zakura/pull/1136)).
- Keep header validation charged to its capacity budget after a supplier disconnects, observe committed headers before reusing released credits, and limit refill wakeups to targets whose capacity reopened
  ([#1136](https://github.com/zakura-core/zakura/pull/1136)).
- Legacy request/response readers enforce each request's remaining response
  budget before allocating payloads. Persistent readers with message tables
  wait for the service's precheck choice before reading frames
  ([#1139](https://github.com/zakura-core/zakura/pull/1139)).

- Serving bounds unsent response counts per peer and across the node. Response
  slots stay held until the final transport write completes, so tiny responses
  cannot accumulate bookkeeping up to the encoded-byte limit alone
  ([#1139](https://github.com/zakura-core/zakura/pull/1139)).
- After NU7, the ZIP 214 Revision 2 funding streams (Zcash Community Grants and the
  lockbox) now end at the third halving as moved by ZIP 218, not the pre-ZIP-218 height.
  No public network sets an NU7 height yet, so behavior does not change today
  ([#1143](https://github.com/zakura-core/zakura/pull/1143)).
- A configured Testnet with `funding_streams = []` now has no funding streams. Before, the
  empty list was ignored and the built-in Testnet streams applied, so a configuration written
  from a network without funding streams did not load back unchanged
  ([#1143](https://github.com/zakura-core/zakura/pull/1143)).
- Public Mainnet and Testnet now reject legacy `testnet_parameters` overrides instead
  of ignoring them or silently selecting different consensus rules. Custom Testnets
  remain configurable through the explicit `network = { ... }` form
  ([#1147](https://github.com/zakura-core/zakura/pull/1147)).
- Configured Testnets now reject overlapping funding stream ranges after applying the
  NU7 Revision 2 end-height adjustment, instead of silently ignoring later streams
  whose ranges overlap the adjusted stream ([#1147](https://github.com/zakura-core/zakura/pull/1147)).
- Reduced memory use when cloning or rolling back non-finalized chains
  containing large transparent output scripts
  ([#1150](https://github.com/zakura-core/zakura/pull/1150)).
- Avoided formatting full blocks and UTXO maps in state tracing spans, reducing
  logging overhead during block processing while retaining block height and hash
  ([#1151](https://github.com/zakura-core/zakura/pull/1151)).
- Reduced copying during block state updates by sharing unchanged output-index
  partitions across chain snapshots
  ([#1153](https://github.com/zakura-core/zakura/pull/1153)).
- Preserved requested block order when serving block data so response limits
  consider earlier hashes first
  ([#1182](https://github.com/zakura-core/zakura/pull/1182)).
- Built published x86-64 binaries and Docker images with portable Pasta field
  arithmetic so they run on CPUs without BMI2 and ADX
  ([#1189](https://github.com/zakura-core/zakura/pull/1189)).
- Reduced copying during block state updates by sharing unchanged transparent
  address index partitions across chain snapshots
  ([#1193](https://github.com/zakura-core/zakura/pull/1193)).
- Reduced copying during block state updates by sharing retained block records
  across chain snapshots
  ([#1194](https://github.com/zakura-core/zakura/pull/1194)).
- Zakura block sync now reserves each body's advertised or committed size instead of the 2 MB worst case: suppliers publish committed sizes when serving headers from finalized state, and requesters read the size hints carried by retained header deliveries again. A later known size can fill a missing hint once, updating queued estimates without replacing verification evidence. Fills are stored in a new state column family, so the database format moves to 29.1.0 without a migration ([#982](https://github.com/zakura-core/zakura/pull/982)).
- A block body matching its requested header hash can exceed its advertised size hint when actual retention capacity is available. Speculative bodies that do not fit are retried after commit progress with their measured size, while the checkpoint window stays fundable ([#982](https://github.com/zakura-core/zakura/pull/982)).
- Validate required coinbase payments against the configured address and amount
  without a P2SH-only assertion, supporting the ZIP 2008 recipient
  ([#1201](https://github.com/zakura-core/zakura/pull/1201)).
- Testnet `getblocktemplate` no longer offers minimum-difficulty work early by
  moving the template timestamp into the future. It offers that work only once
  it is valid, and long polling returns it one second after `maxtime`. Mainnet
  is unchanged ([#1203](https://github.com/zakura-core/zakura/pull/1203)).

## [1.5.0] - 2026-09-24

### Added

- Added the ZIP 218 per-block shielded action limits at NU7. From the configured
  NU7 activation height onwards, blocks may contain at most 330 Orchard actions,
  330 Ironwood actions, 300 Sapling spends plus outputs, no Sprout JoinSplits,
  and a global shielded cost of 330 where each JoinSplit counts twice.
  `getblocktemplate` only selects transactions that fit these limits. Networks
  without an NU7 activation height follow today's consensus
  ([#1027](https://github.com/zakura-core/zakura/pull/1027),
  [#1041](https://github.com/zakura-core/zakura/pull/1041)).
- Rejected mempool transactions whose own shielded actions exceed a ZIP 218
  per-block limit, with misbehavior score 100, because no block can include
  them. ZIP 218 does not specify this rejection
  ([#1027](https://github.com/zakura-core/zakura/pull/1027)).
- Set the ZIP 218 Sprout JoinSplit limit to zero instead of the 25 the ZIP
  names. ZIP 2003 disallows version 4 transactions at NU7, and only version 2,
  3, and 4 transactions can contain JoinSplits, so no block at or after NU7 can
  contain one ([#1027](https://github.com/zakura-core/zakura/pull/1027)).
- Recycle 60% of aggregate transaction fees into NSM from NU7 activation in
  every build. Round the contribution down once per block and require the
  coinbase to claim the remaining fees. Mining templates use the
  same split, and their coinbase `fee` reports only the fees collected by the
  miner ([#1056](https://github.com/zakura-core/zakura/pull/1056)).
- Added ZIP 218 "25-second Block Target Spacing" rules at NU7. From the
  configured NU7 activation height onwards, the rules apply a 25-second block
  target spacing, a 102-block difficulty averaging window, and a block subsidy
  divided by the spacing ratio. Networks without an NU7 activation height keep
  their existing consensus rules ([#1066](https://github.com/zakura-core/zakura/pull/1066),
  superseding [#851](https://github.com/zakura-core/zakura/pull/851)).
- Seeded the NSM balance before NU7 and rejected negative balances from NU7,
  with matching database migration and configurable initial balances
  ([#1070](https://github.com/zakura-core/zakura/pull/1070)).
- Verified reissuance rewards using the actual parent's NSM balance, with
  matching checkpoint funding, rollback, replay, and migration checks
  ([#1073](https://github.com/zakura-core/zakura/pull/1073)).
- Used parent NSM balances in mining templates, coinbase rewards, and subsidy
  RPCs after reissuance activation
  ([#1074](https://github.com/zakura-core/zakura/pull/1074)).
- Added `network.zakura.nat_traversal` to opt in to QUIC NAT traversal with
  native peers. It remains disabled by default; enabling it allows candidate
  address exchange and UDP probes but does not enable relays or external
  discovery ([#968](https://github.com/zakura-core/zakura/pull/968)).
- Added block download and commit byte counters and apply queue depth to the
  existing continuous-sync samples for Dual and Zakura-only runs. The retained
  data can be used to generate charts
  ([#984](https://github.com/zakura-core/zakura/pull/984)).
- `getblockchaininfo` now reports the ZIP 234 NSM value balance as
  `nsmValueBalanceZat`, so the counter can be observed and monitored. It is
  reported beside the monetary totals rather than inside them, so summing
  `valuePools` still yields the money supply
  ([#1106](https://github.com/zakura-core/zakura/pull/1106)).

### Changed

- Extended v1.5.0 Mainnet support through approximately October 25, with the
  last supported height at 3,528,681
  ([#1121](https://github.com/zakura-core/zakura/pull/1121)).
- Updated the common libraries to `1.3.0-alpha.1`, including the removal of
  unused experimental ZIP 233 fields
  ([#1042](https://github.com/zakura-core/zakura/pull/1042)).
- Retain 112 predecessor headers below the finalized anchor and backfill older
  validation contexts at startup, preparing storage for a wider difficulty window
  while preserving current consensus rules
  ([#1045](https://github.com/zakura-core/zakura/pull/1045)).
- Track signed issuance deficits from NU7 and migrate existing databases to format 29. Backfill only NU7 activation onward, leaving historical records unchanged when NU7 is unscheduled or the tip precedes activation. The counter excludes pre-NU7 funds and monetary totals. Older binaries require a pre-upgrade cache or a separate sync. ([#1052](https://github.com/zakura-core/zakura/pull/1052)).
- Every build rejects version 4 transactions from the NU7 activation height
  (ZIP 2003). Mainnet and default Testnet remain unscheduled;
  [#1059](https://github.com/zakura-core/zakura/issues/1059) tracks their
  activation heights ([#1060](https://github.com/zakura-core/zakura/pull/1060)).
- Set the NU7 peer protocol versions to the ZIP 204 values: 170180 on Testnet
  and Regtest, and 170190 on Mainnet
  ([#998](https://github.com/zakura-core/zakura/pull/998),
  [#1060](https://github.com/zakura-core/zakura/pull/1060)).
- Scaled target-spacing-dependent node timing at NU7, including Testnet mining,
  RPC work estimation, sync and gossip lookahead, near-tip detection, stall
  warnings, and checkpoint progress hints
  ([#1066](https://github.com/zakura-core/zakura/pull/1066)).
- Reduced block commit latency by checking retained non-finalized headers in
  memory instead of reading each header from disk
  ([#1069](https://github.com/zakura-core/zakura/pull/1069)).
- Reduced block commit latency by skipping unused non-finalized UTXO snapshots
  for blocks without transparent prevout spends
  ([#1076](https://github.com/zakura-core/zakura/pull/1076)).
- Derive the initial NSM balance from local chain state without RPC, and check
  public-network seeds against the measured values. Configured networks derive
  their seed unless an explicit override is supplied, including zero. Reject
  configured schedules whose derived seed cannot fit the stored balance, and
  repair the seed row when an interrupted migration resumes under new settings
  ([#1077](https://github.com/zakura-core/zakura/pull/1077)).
- Derive NSM reissuance activation from the configured NU7 height using the
  spacing-aware third-halving crossover. Leave reissuance inactive when NU7 is
  unset or no qualifying crossover exists
  ([#1082](https://github.com/zakura-core/zakura/pull/1082)).
- Header-chain startup treats network-policy digest changes as diagnostic.
  Startup audits stored data under the configured policy, warns, and updates
  the digest automatically after a successful audit
  ([#1085](https://github.com/zakura-core/zakura/pull/1085)).
- Upgraded native P2P to Iroh 1.1 through the published Zakura compatibility
  crates and noq 1.2 while retaining the existing
  published Zcash cryptographic dependencies and network defaults. Native peers
  now require protocol 2; mixed old/new dual-stack peers retain legacy TCP, while
  native-only peers require the same transport cohort
  ([#935](https://github.com/zakura-core/zakura/pull/935)).
- A configured native UDP port that is already occupied now fails startup
  instead of silently binding another port. Native endpoints bind only the
  configured address family, and automatic router port mapping is disabled
  ([#935](https://github.com/zakura-core/zakura/pull/935)).
- Keep the connection and unrelated services running when a persistent native
  P2P stream write times out
  ([#943](https://github.com/zakura-core/zakura/pull/943)).
- Trusted secondary nodes carry the primary's block receipt order and reset it
  when the primary process changes, preparing them for first-received mining.
  A primary restart temporarily lowers the secondary's reported height to its
  finalized tip while it reloads recent blocks
  ([#1102](https://github.com/zakura-core/zakura/pull/1102)).
- Bump `zakura-state` to 9.0.0 for the dedicated checkpoint handoff request and
  response variants. Consumers with exhaustive state request or response matches
  must handle the new variants
  ([#972](https://github.com/zakura-core/zakura/pull/972)).
- Reduced header transition work by limiting checkpoint checks to affected
  heights
  ([#1018](https://github.com/zakura-core/zakura/pull/1018)).
- Reduced checkpoint finalization work when updating the retained header height
  ([#1019](https://github.com/zakura-core/zakura/pull/1019)).
- Reduced sync header processing work when the selected chain is unchanged
  ([#1030](https://github.com/zakura-core/zakura/pull/1030)).
- Reduced block commit latency by validating transparent spends against
  borrowed non-finalized UTXO indexes instead of cloning the complete UTXO set
  ([#1109](https://github.com/zakura-core/zakura/pull/1109)).
- `Stream` declares each stream's payload limits, message types, queue depths,
  and write policy as fields, replacing four `Service` hooks
  ([#1115](https://github.com/zakura-core/zakura/pull/1115)).
- Updated the Zakura Common (`zakura-core/common`) crates from `1.3.0-alpha.1`
  to `2.0.0`, replacing the upstream `zcash_protocol`, `zcash_address`, and
  `zcash_transparent` dependencies with the `zakura-protocol`, `zakura-address`,
  and `zakura-transparent` forks
  ([#1144](https://github.com/zakura-core/zakura/pull/1144)).
- Set the NU7 consensus branch ID to `0x77190AD9` from ZIP 259, replacing the
  test-only placeholder; NU7 remains unscheduled on Mainnet and Testnet
  ([#1144](https://github.com/zakura-core/zakura/pull/1144)).

### Removed

- Removed the temporary `nu7` / `nu7-experimental` build feature from
  `zakura-consensus` and `zakurad`. NU7 rules activate by height in every build
  ([#958](https://github.com/zakura-core/zakura/pull/958),
  [#997](https://github.com/zakura-core/zakura/pull/997),
  [#1060](https://github.com/zakura-core/zakura/pull/1060)).
- Remove the explicit `nsm_reissuance_height` configuration override; networks
  with NU7 configured use the calculated crossover
  ([#1082](https://github.com/zakura-core/zakura/pull/1082)).
- Removed the `state.contextual.unspent_utxo_snapshot.duration_seconds` and
  `state.contextual.mined.unspent_utxo_snapshot.duration_seconds` metrics
  because transparent spend validation no longer creates UTXO snapshots
  ([#1109](https://github.com/zakura-core/zakura/pull/1109)).

### Fixed

- Fixed funding-stream address-period calculations on configured Testnets whose
  funding-stream range begins before the first address-period anchor
  ([#1007](https://github.com/zakura-core/zakura/pull/1007)).
- Fixed fork recovery rejecting replacement blocks using size estimates from
  another branch ([#1020](https://github.com/zakura-core/zakura/pull/1020)).
- Avoided generating an extra shielded coinbase proof while assembling block
  templates, reducing `getblocktemplate` latency for shielded mining addresses
  ([#1035](https://github.com/zakura-core/zakura/pull/1035)).
- Fixed the end-of-support halt and `getdeprecationinfo` estimate to follow
  target-spacing changes, preserving the configured support duration across
  network upgrades
  ([#1043](https://github.com/zakura-core/zakura/pull/1043)).
- Correct halving-height estimates on custom networks where a halving occurs
  before Blossom, counting the slow-start shift once
  ([#1046](https://github.com/zakura-core/zakura/pull/1046)).
- Reject non-positive custom halving intervals and intervals that overflow when
  converted to target seconds, preventing panics or incorrect halving indices
  ([#1046](https://github.com/zakura-core/zakura/pull/1046)).
- Use the candidate height for the Testnet mining-template minimum-difficulty
  heuristic and derive node timing estimates and limits from the target-spacing
  schedule, preserving the current NU7 spacing and averaging window
  ([#1047](https://github.com/zakura-core/zakura/pull/1047)).
- Preserved the existing 28-header difficulty-context API while allowing
  callers to supply the wider retained context needed for NU7
  ([#1048](https://github.com/zakura-core/zakura/pull/1048)).
- Preserve deferred funding during slow-start rollback and legacy database replay on configured
  networks. ([#1049](https://github.com/zakura-core/zakura/pull/1049)).
- Limit format-29 Deferred checks to balance changes from the NU7 baseline onward, rejecting inconsistent replay/commit histories without auditing the absolute historical balance. Skip all backfill work when NU7 is unscheduled or has not activated, avoiding unnecessary startup scans and resync requirements on configured networks. ([#1052](https://github.com/zakura-core/zakura/pull/1052)).
- Mark wider retained header validation contexts with a new database format and
  report finalized-state divergence before attempting context repair at startup
  ([#1062](https://github.com/zakura-core/zakura/pull/1062)).
- Fixed Regtest to derive its first halving height from its target spacings, so
  funding-stream recipient rotation remains aligned with subsidy halvings after
  NU7 ([#1066](https://github.com/zakura-core/zakura/pull/1066)).
- Fixed network-height estimates and near-tip detection windows across block
  target spacing changes
  ([#1068](https://github.com/zakura-core/zakura/pull/1068)).
- Bounded the NSM subsidy parent lookup, preserved negative-balance errors, and
  moved mining template proof construction off RPC workers with a shared
  concurrency limit, including long-poll and recovery templates
  ([#1074](https://github.com/zakura-core/zakura/pull/1074)).
- Kept empty templates with precomputed coinbases out of the proof queue so tip
  changes can return work while another proof build runs
  ([#1087](https://github.com/zakura-core/zakura/pull/1087)).
- `getblocktemplate` rebuilds a template whose parent changed while it was being
  built (a new block, an equal-height reorg, or a concurrent caller selecting the
  new tip first) instead of returning a `template parent changed; retry` error
  that made miners drop their current job
  ([#1088](https://github.com/zakura-core/zakura/pull/1088)).
- `getblocktemplate` now rebuilds a superseded template in its fallback-recovery
  path instead of returning a transient error, so miners keep receiving work when
  the chain tip moves during proposal validation
  ([#1090](https://github.com/zakura-core/zakura/pull/1090)).
- Wake idle internal mining solvers when new work arrives instead of waiting out
  a 20-second sleep
  ([#1094](https://github.com/zakura-core/zakura/pull/1094)).
- Mainnet mempool activation and crawling require both near-tip sync throughput
  and a local-clock estimate that the chain tip is within 100 blocks of the
  network tip. The estimate adds a freshness check when peer starvation produces
  zero-length sync rounds. An active mempool disables when the estimate exceeds
  the 1000-block rollback window. The mempool only scores transaction verification
  failures against peers while the estimate is within 100 blocks and verification
  used the current tip height. Branch-ID and lock-time mismatches no longer
  penalize mempool peers. Test networks bypass the clock estimate so sparse mining
  does not disable their mempools. The crawler yields while waiting for a fresh
  tip. Subscribers receive invalidation events when the mempool disables
  ([#27](https://github.com/zakura-core/zakura/pull/27)).
- Prevented continuous-sync canaries from treating a valid Mainnet block gap
  as a stalled node by requiring an exact local header backlog before applying
  the stall deadline
  ([#846](https://github.com/zakura-core/zakura/pull/846)).
- Reported continuous metrics failures as unavailable status evidence instead
  of misclassifying them as sync stalls
  ([#846](https://github.com/zakura-core/zakura/pull/846)).
- Stopped a dual-stack run as soon as legacy fallback takes over block sync,
  and named the handoff as the failure reason instead of reporting missing
  header evidence
  ([#846](https://github.com/zakura-core/zakura/pull/846)).
- Required exact committed heights from both nodes before the cluster monitor
  treats peer advancement as sync-stall evidence
  ([#846](https://github.com/zakura-core/zakura/pull/846)).
- Retained native per-IP admission limits across concurrent connections to the
  same identity, and disabled the new QUIC NAT traversal address exchange and
  peer-directed probes
  ([#935](https://github.com/zakura-core/zakura/pull/935)).
- Dual-stack checkpoint sync can recompute from current commitment trees when
  compatible native peers cannot supply VCT metadata. Nodes already using frozen
  VCT trees still wait for authenticated metadata
  ([#935](https://github.com/zakura-core/zakura/pull/935)).
- Reduced header-fetch waits during integrated chain sync by preparing a
  checkpoint-sized prefix when admitted block work is running low
  ([#938](https://github.com/zakura-core/zakura/pull/938)).
- Prevent checkpoint verification stalls when the verifier rejects a side-chain
  block while the state commits a verified checkpoint range, or when a canceled
  caller drops recovery from a failed state commit
  ([#939](https://github.com/zakura-core/zakura/pull/939)).
- Prevent sync restart loops after transient UTXO lookup and post-checkpoint
  verification timeouts by retrying affected blocks while parent commits finish.
  Wait up to two minutes for pending commits before accepting duplicate blocks,
  reject forged checkpoint-handoff heights, and avoid overflow with high custom
  checkpoints. Report bodies that fail their transaction Merkle root as payload
  mismatches before checking the coinbase height. Reject and score missing inputs
  proven against any committed parent, before and after the UTXO wait. Drop
  blocks whose parent is neither committed nor in flight without restarting sync
  ([#940](https://github.com/zakura-core/zakura/pull/940)).
- Keep native P2P session setup and recovery responsive under congestion, and
  release stream capacity safely when sessions end
  ([#943](https://github.com/zakura-core/zakura/pull/943)).
- Reject disallowed messages and malformed buffered responses even after a
  session fails, while preserving block download stall penalties without
  penalizing local delays
  ([#943](https://github.com/zakura-core/zakura/pull/943)).
- Settle outgoing GetBlocks request ownership exactly once across expiry,
  cancellation, and reset, including requests still queued for transport.
  Return every unsent height immediately when any part of a queued request
  expires, preserving received bodies and replacement requests. Discard
  already-committed heights during request cleanup after a forward reset.
  Retire requests skipped or expired before writing without charging the peer
  for an unanswered probe or timeout, including floor watchdog avoidance.
  Retire queued requests immediately when a competing body makes them unwritable,
  preserving the received body and returning the remaining unsent work.
  Give initial probes and queued responses time to arrive from slow peers,
  while preserving the shorter floor rescue deadline for measured peers in
  both byte-count and block-count modes
  ([#944](https://github.com/zakura-core/zakura/pull/944)).
- Preserve the first invalid-block verdict when another invalid verdict arrives
  with different evidence or a different rule
  ([#948](https://github.com/zakura-core/zakura/pull/948)).
- Refuse to resume an interrupted VCT sync on the legacy P2P stack, with a
  diagnostic identifying the required configuration
  ([#948](https://github.com/zakura-core/zakura/pull/948)).
- Allow read-only access to an interrupted VCT database when checkpoint sync,
  VCT fast sync, or native P2P is disabled
  ([#948](https://github.com/zakura-core/zakura/pull/948)).
- Return an error from `getblocktemplate` when the state cannot supply a complete
  difficulty window
  ([#948](https://github.com/zakura-core/zakura/pull/948)).
- Fixed pruned nodes advertising block bodies they no longer retain to native
  block-sync peers, including after restarts and further pruning
  ([#966](https://github.com/zakura-core/zakura/pull/966)).
- Fixed native sync stalling after its only VCT auxiliary supplier temporarily
  replies busy. Retry that supplier after its next valid status, even when its tip
  is unchanged, while keeping other suppliers available. Clear temporary retry
  history on disconnect or session replacement so a reconnected supplier can be
  used immediately. Rotate suppliers after successful repairs and refusals so each
  waiting peer gets a fair turn.
  Keep serving unchanged header paths while the node syncs, with coherent page
  snapshots and finalized metadata matched to the requested branch. Resolve
  ancestry outside commit locks and stop at the requested locator so small header
  requests do not stall state transitions while scanning the retained graph.
  Peer serving leases no longer prevent old forks from being pruned to admit a
  better-work branch. Release serving capacity before returning each page so idle
  peers cannot keep all general serving slots between requests. Reuse bounded
  continuation indexes so small pages do not repeat ancestry lookups
  ([#970](https://github.com/zakura-core/zakura/pull/970)).
- Fixed incomplete committed-payload reporting after block-sync queue cleanup.
  Continuous-sync runs enable accurate accounting through the opt-in
  `sync-metrics` feature, with stable sampling windows for detailed commit rates.
  Native continuous-sync runs retain progress samples every 10 seconds.
  Normal builds omit the commit-byte counter
  ([#986](https://github.com/zakura-core/zakura/pull/986)).
- Fixed a panic when a build without an NU7 consensus branch ID adds an NU7
  activation block to the history tree. The block now fails to commit with
  `HistoryTreeError::MissingBranchId`. VCT verification preserves this local
  error without rejecting peer deliveries. Startup rejects stored snapshots
  that require a missing branch ID before exposing the database. The format
  check also reports snapshot decoding errors. Fallible primitive history tree constructors
  reject upgrades without a branch ID
  ([#998](https://github.com/zakura-core/zakura/pull/998)).
- Fixed `getblockchaininfo` and other ZEC-valued RPC responses failing to parse
  with "loss of precision parsing ZEC value", which affected roughly one in
  seven value pool balances and became constant after NU7
  ([#1105](https://github.com/zakura-core/zakura/pull/1105)).
- Keep sync moving after the final checkpoint when full-verification blocks are
  already queued and no further state requests arrive, without reporting a
  committed block as failed if the handoff notification is delayed
  ([#972](https://github.com/zakura-core/zakura/pull/972)).
- Prevent semantic children from ending checkpoint sync before the configured
  boundary and disabling further checkpoint writes
  ([#972](https://github.com/zakura-core/zakura/pull/972)).
- Reject Regtest configurations with insufficient mandatory checkpoints during
  configuration parsing instead of panicking during startup or block validation
  ([#972](https://github.com/zakura-core/zakura/pull/972)).
- Fixed block-sync pauses when provider latency estimates expire, so ready blocks
  are requested promptly ([#1006](https://github.com/zakura-core/zakura/pull/1006)).
- Keep newly accepted forks available for extension at the retention limit and
  allow evicted blocks to be downloaded again. Clear stale header verification
  records after normal commits and reconsideration. Preserve shared transaction
  outputs when removing a fork so pending block verification can continue
  ([#1104](https://github.com/zakura-core/zakura/pull/1104)).

## [1.4.0] - 2026-09-10

### Added

- Zakura now advertises prepared mined blocks after expected-work validation and state admission
  ([#748](https://github.com/zakura-core/zakura/pull/748)).
- Zakura now reuses prepared mining candidates through `workid`
  ([#748](https://github.com/zakura-core/zakura/pull/748)).

### Changed

- Raised the minimum supported Rust version to 1.97 for `zakurad` and the
  internal crates ([#903](https://github.com/zakura-core/zakura/pull/903)).
- Updated the Zakura Common (`zakura-core/common`) crates from `1.1.0` to
  `1.2.0`
  ([#925](https://github.com/zakura-core/zakura/pull/925)).
- Shortened the end-of-support window to 21 days so v1.4.0 halts at block
  3,504,731 — the same halt block and date (~2026-10-03) as v1.3.2
  ([#915](https://github.com/zakura-core/zakura/pull/915),
  [#927](https://github.com/zakura-core/zakura/pull/927),
  [#952](https://github.com/zakura-core/zakura/pull/952)).

### Fixed

- Zakura withdraws rejected mining templates, stops affected internal mining work, and
  validates empty-template recovery before returning a replacement
  ([#748](https://github.com/zakura-core/zakura/pull/748)).
- Zakura bounds mined submissions and contextual writes, and returns `inconclusive` when a mined
  block must wait for its parent or verification capacity
  ([#748](https://github.com/zakura-core/zakura/pull/748)).
- Zakura blocks optimistic relay while earlier contextual writes or operator changes can move
  the selected tip ([#748](https://github.com/zakura-core/zakura/pull/748)).
- Zakura avoids duplicate all-peer inventory delivery
  ([#748](https://github.com/zakura-core/zakura/pull/748)).
- Header sync now repairs contiguous ranges of missing VCT roots in one
  request. Checkpoint commits now resume immediately after a header-chain
  commit instead of polling every 500 ms. A parked checkpoint also clears a
  resource-stall alarm itself, so it can no longer wait for an insertion that
  the alarm would refuse. These changes improve checkpoint catch-up for
  retained states with large missing-root gaps
  ([#893](https://github.com/zakura-core/zakura/pull/893)).
- The stalled-height diagnostic now measures the parked block's complete wait,
  so a changing missing height no longer postpones the operator error or clears
  the gauge before the block commits
  ([#893](https://github.com/zakura-core/zakura/pull/893)).
- A repair supplier that refuses or withholds its response no longer ends the
  scheduling round for the remaining candidates, and an unresponsive supplier
  is now charged like any other timed-out peer
  ([#893](https://github.com/zakura-core/zakura/pull/893)).
- Added a check on the combined chain value-pool balance as defence in depth
  ([#911](https://github.com/zakura-core/zakura/pull/911)).
- Fixed serial UTXO lookup delays during block verification of transactions
  with many transparent inputs. The verifier overlaps up to 64 responses per
  transaction and admits one lookup at a time to preserve state responsiveness
  ([#918](https://github.com/zakura-core/zakura/pull/918)).

## [1.3.2] - 2026-09-05

### Added

- Added metrics, dashboard visibility, and alerts for the existing Mainnet
  end-of-support schedule
  ([#867](https://github.com/zakura-core/zakura/pull/867)).

<!-- release-readiness: allow-patch; reason: The added metrics are backwards compatible, and the Changed entry is an internal dependency update with no operator-facing behavior change. -->
- Added the `sync.block.first_received.count` metric, whose `source` label
  reports whether Zakura or legacy TCP first delivers each complete block body
  ([#882](https://github.com/zakura-core/zakura/pull/882)).

### Changed

- Updated the Zakura Common (`zakura-core/common`) crates from `1.0.1` to
  `1.1.0`
  ([#885](https://github.com/zakura-core/zakura/pull/885)).

### Fixed

- Fixed header-chain auxiliary admission so retention can free aggregate
  capacity before the planner enforces retained delivery limits. The engine
  retains one copy of each semantic payload and one rooted payload per supplier.
  The per-header semantic-payload limit increases from 16 to 32. Event-local
  bounds still protect projection work
  ([#845](https://github.com/zakura-core/zakura/pull/845)).
- Prevented header sync from admitting VCT auxiliary input that durable state
  already retains or has rejected or disputed. Each repair now claims the exact
  durable episode. Header sync rotates suppliers after peer-attributed failures.
  It does not retry a failed supplier while that supplier remains connected.
  It releases disconnected supplier identities so connection churn cannot
  exhaust the supplier history. Durable state continues to exclude rejected or
  disputed input after a supplier disconnects. Header sync waits when no
  eligible supplier remains. An auxiliary-capacity refusal waits until state
  reports available capacity
  ([#847](https://github.com/zakura-core/zakura/pull/847)).
- Prevented peer serving and misbehavior-report traffic from consuming the
  block-sync action capacity reserved for needed-body refill recovery
  ([#849](https://github.com/zakura-core/zakura/pull/849)).
- Preserved deterministic invalid-body evidence and retry state until the
  block-sync driver accepts each persistence action
  ([#850](https://github.com/zakura-core/zakura/pull/850)).
- Retried failed block-sync needed-body state queries through action-queue
  contention without letting stale failures cancel newer query ownership
  ([#852](https://github.com/zakura-core/zakura/pull/852)).
- Stopped the node when the critical block-sync driver exits unexpectedly
  instead of leaving native services running without block application
  ([#853](https://github.com/zakura-core/zakura/pull/853)).
- Legacy synchronization now preserves checkpoint work across temporary tip refresh timeouts
  ([#884](https://github.com/zakura-core/zakura/pull/884)).

### Security

- Restricted administrative RPC methods to authenticated Mainnet and Testnet
  listeners while keeping them available through an optional
  `rpc.admin_listen_addr` loopback listener. The unauthenticated listener
  remains intended for protected downstream connectivity, not arbitrary
  Internet traffic ([#876](https://github.com/zakura-core/zakura/pull/876)).

## [1.3.1] - 2026-09-02

### Changed

- Updated the Zakura Common (`zakura-core/common`) crates from `1.0.0` to
  `1.0.1`
  ([#844](https://github.com/zakura-core/zakura/pull/844)).
- Shortened the end-of-support window to 27 days so v1.3.1 halts at block
  3,501,339 — the same halt block and date (~2026-09-30) as v1.3.0
  ([#863](https://github.com/zakura-core/zakura/pull/863)).
  <!-- release-readiness: allow-patch; reason: The Changed entries are the backwards-compatible Zakura Common 1.0.1 patch adoption and this end-of-support alignment; v1.3.1 stays on the 1.3 line so it keeps the v1.3.0 halt schedule. -->

### Fixed

- Reduced `getblockchaininfo` latency by reusing the periodic database disk-size measurement
  ([#854](https://github.com/zakura-core/zakura/pull/854)).

### Security

- Replaced the yanked transitive `chacha20 0.10.1` dependency with `0.10.2`,
  whose SSE2 backend no longer emits an SSE4.1 instruction that crashes
  `zakurad` on x86 CPUs without SSE4.1 support
  ([#844](https://github.com/zakura-core/zakura/pull/844)).

## [1.3.0] - 2026-08-29

### Added

- Added fork-aware, bounded header and block synchronization with crash-atomic
  header-chain persistence, contextual validation, resumable startup
  reconstruction, and header-time authentication of peer-supplied
  verified-commitment-tree metadata
  ([#586](https://github.com/zakura-core/zakura/pull/586)).
- Embedded published completed subtree roots alongside the Mainnet last checkpoint, letting a
  verified-commitment-trees fast-synced node serve `z_getsubtreesbyindex` through that last
  checkpoint. Published roots never displace the node's own rows. A node that fast-synced at an
  older checkpoint still uses a newer artifact, but only for history below its original handoff
  ([#593](https://github.com/zakura-core/zakura/pull/593)).
- Published subtree roots are proven against the note commitment frontier that pins them, so an
  artifact with wrong or missing roots is rejected rather than served. The check runs at
  generation, on the embedded artifact in CI, and on a candidate bundle before the release-state
  update workflow imports it ([#593](https://github.com/zakura-core/zakura/pull/593)).
- Mainnet checkpoint export now extends the completed subtree roots embedded in the binary using
  retained database rows, allowing a pruned VCT node to publish the next coupled checkpoint,
  frontier, and subtree artifacts. Added `verify-historical-treestates` to prove an artifact
  against a frontier without a state database
  ([#593](https://github.com/zakura-core/zakura/pull/593)).
- The release-state update workflow now imports the subtree-root artifact alongside the checkpoint
  list and frontier, enforcing that published roots are only ever appended to
  ([#593](https://github.com/zakura-core/zakura/pull/593)).
- Applications can now embed `zakurad` to register custom Zakura p2p services and advertise them through discovery
  ([#594](https://github.com/zakura-core/zakura/pull/594)).
- `zakura_consensus::clear_shielded_verification_caches` forgets every cached
  shielded bundle verification. It is hidden from the documentation and exists
  for benchmarks, which must start each iteration with cold caches to measure
  verification rather than cache hits. Clearing a cache only costs a
  re-verification ([#600](https://github.com/zakura-core/zakura/pull/600)).
- Added peer software identifiers (`subver`) and advertised protocol versions
  to the `getpeerinfo` RPC response ([#730](https://github.com/zakura-core/zakura/pull/730)).
- Mainnet now ships a reviewed historical frontier grid, so a verified-commitment-trees
  fast-synced archive node serves `z_gettreestate` and the `getblock`/`getblockheader` tree
  sizes across its absent band with no deployment-time configuration. Serving previously
  required pointing `state.historical_frontier_artifact` at a grid; that setting remains, now
  as an override for tests and custom networks. The grid carries no trust weight — every entry
  is still checked against the authenticated root this node already stores before it anchors
  anything — but the bytes a build embeds are bound to the committed provenance manifest, so a
  grid that has fallen out of step with the embedded checkpoint list fails CI rather than
  leaving the band silently unavailable
  ([#703](https://github.com/zakura-core/zakura/pull/703),
  [#739](https://github.com/zakura-core/zakura/pull/739)).
- Added opt-in historical treestate serving for verified-commitment-tree fast-synced archive nodes.
  When `state.historical_frontier_artifact` names a sparse frontier grid, the node replays retained
  block bodies from the nearest root-verified anchor and serves the result only after reproducing
  its authenticated root. Missing or unusable grids and pruned nodes continue to report the typed
  historical-tree-unavailable error
  ([#775](https://github.com/zakura-core/zakura/pull/775)).
- Added the `getchaintips` RPC method to `zakurad`
  ([#796](https://github.com/zakura-core/zakura/pull/796)). Operators no longer
  have to send the call to the zcashd-compat sidecar, where it scans the whole
  block index under `cs_main` and stalls every other RPC for seconds. Zakura
  reads only the chains it holds in memory, so the cost is bounded by the number
  of tracked forks rather than by the height of the chain.

  The two nodes report different tips. zcashd never prunes its block index, so it
  lists every stale tip it has ever seen. Zakura lists the tips that are still
  live: the best chain, the non-finalized forks, recently invalidated branches,
  and the selected header chain when some block bodies are unavailable. Zakura
  does not return zcashd's `valid-headers` or `unknown` statuses. `branchlen` for
  an `invalid` tip can be short, because Zakura tracks a limited number of forks
  and can drop the chain that the branch forked from.

### Changed

- Changed native/legacy sync handoff, header capability readiness, and ordered
  service demand to use one explicit lifecycle coordinator, preventing legacy
  fallback from applying blocks while an accepted native apply is still live
  ([#586](https://github.com/zakura-core/zakura/pull/586)).
- Sapling bundle verification is now cached, so a transaction's Sapling proofs
  and signatures are not verified a second time when the block that mines it
  arrives. This extends the Orchard and Ironwood cache added in #597 to the
  remaining shielded pool, under the same transaction-ID key
  ([#600](https://github.com/zakura-core/zakura/pull/600)).
- The shielded verification cache metrics moved from
  `zakura.consensus.halo2.cache.{hit,miss,insert,evict,size}` to
  `zakura.consensus.cache.{hit,miss,insert,evict,size}`, each carrying a
  `verifier` label whose values are `halo2_pre_nu6_2`, `halo2_nu6_2`,
  `halo2_nu6_3_onward` and `groth16_sapling`. Each Orchard circuit era now
  reports its own hit rate instead of the three sharing one series. The
  explicit-flush log for the Sapling batch also reports `groth16_sapling`
  instead of `sapling`, matching that verifier's other metrics
  ([#600](https://github.com/zakura-core/zakura/pull/600)).
- Zakura derives auxiliary outcomes from exact state observations. It removes the caller-selected
  verdict API. It validates untrusted durable outcomes before recovery promotes them. It requests
  replacement auxiliary data when a retained successor lacks a usable witness. Version 2 changes
  the auxiliary outcome encoding. Zakura atomically migrates version-1 header-chain databases at
  startup without requiring a resync
  ([#667](https://github.com/zakura-core/zakura/pull/667)).
- Zakura bounds every header-chain startup collection before RocksDB decodes durable rows
  ([#667](https://github.com/zakura-core/zakura/pull/667)).
- Block and checkpoint verification now reject a block whose header carries an
  invalid version or an unrepresentable timestamp before computing its hash.
  Canonical deserialization already enforced the version rule, so this closes
  the gap for in-memory headers that never went through the parser, such as
  block proposals and locally constructed blocks
  ([#674](https://github.com/zakura-core/zakura/pull/674)).
- The provisional header-chain durable format moves from version 2 to version 3 to store the
  complete network policy. Startup still migrates a released Mainnet version-1 database. Startup
  rejects version-1 Testnet and Regtest databases because that format cannot authenticate their
  configurable policy. Version 2 is unreleased and has no migration path, so a header-chain
  database on that version must be deleted and resynchronized. The startup error names the
  required version ([#692](https://github.com/zakura-core/zakura/pull/692)).
- The public header-chain transition API now includes shared `FinalityWitnessProof` values,
  structured full-state provenance, and authenticated `DiskMigration` finality sources. This
  change updates the provisional database schema and Rust types. It does not change the wire
  protocol or user configuration
  ([#707](https://github.com/zakura-core/zakura/pull/707)).
- Changed the published dependency graph to use the coordinated Zakura
  Common forks, so crate consumers resolve the Zakura implementations
  instead of their upstream equivalents
  ([#749](https://github.com/zakura-core/zakura/pull/749)).
- The Mainnet release-state bundle now carries the historical frontier grid alongside the
  checkpoint list, VCT frontier, and completed-subtree roots, and the four are one required
  set, so a replacement checkpoint list can never ship without its coupled release state.
  Bundle fetching requires the grid and verifies its digest, the importer requires each update
  to extend the previously published grid rather than rewrite it, and the provenance manifest
  records its digest, size, and entry count
  ([#703](https://github.com/zakura-core/zakura/pull/703),
  [#735](https://github.com/zakura-core/zakura/pull/735)).

- The grid is distributed as an exact-pinned crates.io package built from
  `crates/zakura-assets/` rather than committed to this repository. At ~2.1 MB regenerated on
  every weekly refresh, committing it would add that much to git history each time; the payload
  is generated at publish time and never enters git. The version is
  `0.<last_checkpoint>.<revision>`, so the pin states which checkpoint the payload covers, and
  the release-state workflow publishes the grid before opening the pull request that pins it,
  because cargo can only resolve a version that already exists.
  `scripts/check-release-state.sh` holds the pin against the provenance manifest without cargo
  and now runs on every pull request, while `embedded_mainnet_final_frontiers_parse` hashes the
  bytes the dependency supplies and holds them against the manifest's recorded digest
  ([#703](https://github.com/zakura-core/zakura/pull/703),
  [#763](https://github.com/zakura-core/zakura/pull/763)).
- Reduced contextual block verification latency by removing redundant UTXO
  copies ([#779](https://github.com/zakura-core/zakura/pull/779)).
- The Mainnet release-state asset package is now published as `zakura-assets` rather than
  `valargroup-zakura-assets`. The prefixed name was a stand-in taken while `zakura-assets` was
  reserved but unpublishable, and the workspace pin carried a `package` alias to translate
  between the dependency name and the published one. Both now agree, so the pin, the packer, and
  the release-state coupling gate all refer to `zakura-assets` and nothing else. Consumers that
  build `zakura-state` from crates.io resolve the renamed package; the payload, the
  `0.<last_checkpoint>.<revision>` version scheme, and the digest the provenance manifest binds it
  to are unchanged
  ([#793](https://github.com/zakura-core/zakura/pull/793)).
- Reduced non-finalized chain snapshot latency by sharing immutable contextual
  UTXO maps ([#780](https://github.com/zakura-core/zakura/pull/780)).
- A commitment-root repair that no connected peer can supply now reports why each peer was
  excluded and escalates after 60 seconds
  ([#821](https://github.com/zakura-core/zakura/pull/821)).
- Updated the `zakura-core/common` crates to their final `1.0.0` release,
  picking up Orchard/halo2 proving and verification performance improvements
  ([#824](https://github.com/zakura-core/zakura/pull/824),
  [#839](https://github.com/zakura-core/zakura/pull/839),
  [#842](https://github.com/zakura-core/zakura/pull/842)).
- Sped up Orchard note commitment tree updates during sync by about 2x by
  evaluating `MerkleCRH^Orchard` with the Zakura Common libraries' new
  weighted fixed-length Sinsemilla evaluator, for a one-time 3.75 MiB
  in-memory table
  ([#824](https://github.com/zakura-core/zakura/pull/824)).
- Shortened this release's end-of-support window from 40 to 31 days, so
  Mainnet `zakurad` nodes running it halt at block 3,501,339, estimated
  2026-09-30 — the day before October 1st. End-of-support warnings begin
  3 days earlier ([#825](https://github.com/zakura-core/zakura/pull/825),
  [#843](https://github.com/zakura-core/zakura/pull/843)).
- Zakura now routes transaction-verifier and mempool state reads around the
  serialized read-write state buffer
  ([#784](https://github.com/zakura-core/zakura/pull/784)).

### Removed

- Removed the height-keyed header-root authentication lane and its durable
  frontier; the committer now verifies supplied roots before persistence
  ([#586](https://github.com/zakura-core/zakura/pull/586)).
- Removed the unsupported `zakurad copy-state` debugging command and its
  custom environment-prefix configuration loader
  ([#716](https://github.com/zakura-core/zakura/pull/716)).
- Removed the deprecated Zebra-era Rust type aliases in `zakura-rpc` 8.0.0
  ([#723](https://github.com/zakura-core/zakura/pull/723)). Crate consumers
  should replace them as follows:

  - `GetInfo` with `GetInfoResponse`;
  - `AddressStrings` with `GetAddressBalanceRequest`;
  - `AddressBalance` with `GetAddressBalanceResponse`;
  - `SentTransactionHash` with `SendRawTransactionResponse`;
  - `GetBlock` with `GetBlockResponse`;
  - `GetBlockHeader` with `GetBlockHeaderResponse`;
  - `GetBlockHeaderObject` with `BlockHeaderObject`;
  - `GetBlockHash` with `GetBlockHashResponse`;
  - `GetBestBlockHeightAndHash` with `GetBlockHeightAndHashResponse`;
  - `GetRawTransaction` with `GetRawTransactionResponse`;
  - `GetAddressUtxos` with `Utxo`; and
  - `BlockSubsidy` with `GetBlockSubsidyResponse`.

  RPC endpoints and wire formats are unchanged.
- Removed five deprecated Rust compatibility methods from `zakura-rpc`
  ([#726](https://github.com/zakura-core/zakura/pull/726)). Crate consumers
  should replace them as follows:

  - `GetInfoResponse::from_parts` with `GetInfoResponse::new`;
  - `GetAddressBalanceRequest::new_valid` with
    `GetAddressBalanceRequest::new` and rely on server-side validation;
  - `SendRawTransactionResponse::inner` with
    `SendRawTransactionResponse::hash`;
  - `Utxo::from_parts` with `Utxo::new`; and
  - `GetAddressTxIdsRequest::from_parts(addresses, start, end)` with
    `GetAddressTxIdsRequest::new(addresses, Some(start), Some(end))`.

  The deprecated treestate compatibility methods remain available. RPC
  endpoints and wire formats are unchanged.

### Fixed

- Fixed header-sync work and memory retention across body commits, finality
  advances, peer terminal paths, process restarts, and committed resource-limit
  refusals
  ([#586](https://github.com/zakura-core/zakura/pull/586)).
- Improved native scratch-sync commit throughput by caching immutable trust
  data, using bounded exact-key lookups, parallelizing independent header
  checks, and refilling the bounded header window before it is exhausted
  ([#586](https://github.com/zakura-core/zakura/pull/586)).
- Fixed `zakurad` silently accepting an expired or not-yet-valid RPC TLS
  certificate at startup. It now logs a warning naming the certificate file and
  the date the certificate fails on before opening the listener, so operators
  can diagnose rejected client handshakes
  ([#627](https://github.com/zakura-core/zakura/pull/627)).
- Refused header-chain transitions before commit when protected retained paths
  exceed configured bounds. Retention uses bounded candidate passes only under
  pressure, recovers stalled headers-only state, and reports exact structural
  work budgets
  ([#665](https://github.com/zakura-core/zakura/pull/665)).
- Improved checkpoint-sync performance by applying header graph updates incrementally
  ([#679](https://github.com/zakura-core/zakura/pull/679)).
- Fixed fork-aware header-chain upgrades so nodes atomically discard obsolete
  header-overlay indexes instead of requiring a state resync
  ([#688](https://github.com/zakura-core/zakura/pull/688)).
- Fixed initial header DAG migration startup so it does not rescan every
  historical finalized header
  ([#689](https://github.com/zakura-core/zakura/pull/689)).
- Stopped labeling network Prometheus counters by peer address, so `/metrics`
  stays bounded on long-lived public listeners
  ([#697](https://github.com/zakura-core/zakura/pull/697)).
- Fixed block sync so selected-header extensions preserve in-flight body work
  instead of downloading the bounded checkpoint window again
  ([#700](https://github.com/zakura-core/zakura/pull/700)).
- Accepted header batches that finalize past headers the same transition
  inserted. A batch longer than the local finality depth advanced the finalized
  frontier above a header it had just inserted, and the graph transition rejected
  it, so header sync stalled on every retry of that batch
  ([#706](https://github.com/zakura-core/zakura/pull/706)).
- Stopped leaking one header child-index entry on every finality advance. The
  advance deletes the new finalized frontier's parent, and the transition then
  restored a child edge under that deleted parent
  ([#706](https://github.com/zakura-core/zakura/pull/706)).
- Fixed startup of version-one header-chain databases so the supported migration runs without
  requiring a resync
  ([#710](https://github.com/zakura-core/zakura/pull/710)).
- Fixed startup of version-two header-chain databases so they migrate to the current
  format without a resync
  ([#715](https://github.com/zakura-core/zakura/pull/715)).
- Fixed a panic in the batch verification services. `Batch::poll_ready` polled the shared
  worker task handle after that task had finished, which Tokio panics on, and propagated a
  worker panic while holding the handle's mutex, which poisoned it. Once a batch worker
  exited, the next readiness check on any clone of that verifier panicked instead of
  returning the worker's error. The finished handle is now taken out of the shared slot, and
  the lock is released before the panic is propagated, so every later caller receives the
  worker error ([#728](https://github.com/zakura-core/zakura/pull/728)).
- Rejected configured network parameters that made block validation panic at a later height:
  funding stream numerators that overflow, a receiver configured twice in one funding stream,
  funding stream addresses that are not P2SH, lockbox disbursement addresses that do not parse
  or are not P2SH, lockbox disbursement amounts that do not sum to a valid amount, and slow
  start intervals that make the founders reward inexact
  ([#729](https://github.com/zakura-core/zakura/pull/729)).
- Clamped the batch verifier's concurrent batch limit to at least one, so the batch worker can
  no longer be built in a state where it panics on its first poll and fails every request, and
  saturated request weight accumulation so an overflowing weight can no longer strand its
  callers' responses
  ([#729](https://github.com/zakura-core/zakura/pull/729)).
- Fixed a sync throughput collapse on nodes running the Zakura header chain.
  Trimming the bounded finality history located the record to evict by walking
  from the start of its column family, and because each eviction deletes the
  lowest key there, that walk stepped over one more tombstone per eviction ever
  performed. The window is too small to trigger the compaction that would collect
  them, so per-block commit time grew without bound once the ring filled: a
  dual-stack Mainnet sync went from 254 to 8.6 blocks per second between height
  9.6k and 928k and could no longer reach the tip. Eviction now seeks past the
  published checkpoint epoch, which is O(1) and independent of how many evictions
  preceded it. An existing state directory gets the fix on its next eviction
  without a migration
  ([#731](https://github.com/zakura-core/zakura/pull/731)).
- Fixed startup of version-three header-chain databases so they migrate to the current
  format without a resync, including nodes whose work origin is below the migrated
  finalized frontier
  ([#736](https://github.com/zakura-core/zakura/pull/736)).
- Backed off repeated bootstrap dials when a peer closes short-lived Zakura
  connections ([#741](https://github.com/zakura-core/zakura/pull/741)).
- Fixed a sync halt on nodes running the Zakura header chain. Checkpoint finality
  evidence is bound to the state version the state writer read, but the combined
  auxiliary-then-checkpoint path installed the auxiliary transition before it
  planned finality. The auxiliary transition advanced the version and caused the
  planner to persist mismatched checkpoint provenance. The combined path now
  validates and records provenance against the pre-auxiliary snapshot. The
  combined path returns `Stale` before staging the auxiliary transition when the
  checkpoint request names an old state version
  ([#746](https://github.com/zakura-core/zakura/pull/746)).
- Fixed checkpoint recovery after a hard state commit error. Sibling checkpoint
  commits could queue late reset requests that rewound the recovered verifier and
  reopened a permanent block gap. The verifier now coalesces resets by commit
  generation and ignores late resets from an earlier generation
  ([#746](https://github.com/zakura-core/zakura/pull/746)).
- Fixed header-chain startup when a release migrates an older disk format and
  extends the checkpoint list in the same binary, so nodes can upgrade without
  a resync
  ([#765](https://github.com/zakura-core/zakura/pull/765)).
- Fixed block sync peer routines panicking when concurrent retry state changes
  emptied a selected work range. The routine now evaluates retry state once per
  item, keeps a nonempty contiguous range, and carries the checked retry
  deadline into its next wait
  ([#818](https://github.com/zakura-core/zakura/pull/818)).
- Fixed the legacy block syncer restarting an entire sync round after one transient peer or
  transport failure. The syncer now retries the affected block hash with a bounded budget and
  preserves the other download and checkpoint verification tasks. The syncer limits each transient
  hash to eight peer requests per sync round. A replacement download also stops waiting and
  restarts the round if the network stays unready past the download timeout
  ([#819](https://github.com/zakura-core/zakura/pull/819)).
- Fixed a sync halt when a checkpoint commit needed verified commitment-tree metadata from peers
  that had advanced past the stalled node. Repair now accepts any peer that can reach the exact
  height. Serving resolves finalized targets through a reserved one-header path in finalized
  indexes
  ([#821](https://github.com/zakura-core/zakura/pull/821)).
- Fixed commitment-root repair retries that could restart on every missing-root poll, discard
  scheduler state, penalize the wrong supplier, duplicate local work, or miss connected suppliers.
  Repair now preserves exact ownership and attribution while it rotates through bounded supplier
  cycles
  ([#821](https://github.com/zakura-core/zakura/pull/821)).
- Fixed authentication-sweep repair masking a blocked checkpoint committer repair. The committer
  now takes priority until its checkpoint commits, then the sweep resumes
  ([#821](https://github.com/zakura-core/zakura/pull/821)).
- Fixed authentication-sweep repair stopping after it rejected a replacement at the same height.
  Rejection now starts a new repair generation, while repeated missing-root observations remain in
  the current generation
  ([#821](https://github.com/zakura-core/zakura/pull/821)).
- Fixed checkpoint-handoff repair stopping after it rejected roots without a successor witness.
  Each rejected delivery now starts one deduplicated replacement generation
  ([#821](https://github.com/zakura-core/zakura/pull/821)).
- Fixed an indefinite node stall when local preparation or application of commitment-root repair
  remained pending. The node now exits with an error after 30 minutes so its supervisor can restart
  it
  ([#821](https://github.com/zakura-core/zakura/pull/821)).
- Fixed dual-stack nodes waiting forever to start legacy fallback when native block sync holds an
  incomplete checkpoint range. Legacy fallback can now supply the missing bodies and resume block
  verification
  ([#823](https://github.com/zakura-core/zakura/pull/823)).
- Allowed Windows tools to check out and package `zakura-header-chain`
  ([#829](https://github.com/zakura-core/zakura/pull/829)).
- Fixed native sync stalls caused by header retention evicting a full-state fork. The node now
  completes affected descendant operations and exits if legacy fallback waits 30 minutes for
  native applies to drain ([#831](https://github.com/zakura-core/zakura/pull/831)).
- Suppressed node-local watchdog alerts during planned `zakura-compat` restarts
  ([#835](https://github.com/zakura-core/zakura/pull/835)).

### Security

- Updated dependencies to address published security advisories and expanded
  supply-chain review coverage
  ([#619](https://github.com/zakura-core/zakura/pull/619)).
- Disabling proof of work now requires an authenticated custom network
  configuration. A configuration claiming `disable_pow` for Mainnet or the
  default public Testnet is refused with an error instead of silently waiving
  Equihash verification. The waiver path still validates solution shape, so a
  short Regtest-shaped solution cannot be accepted on a larger network
  ([#674](https://github.com/zakura-core/zakura/pull/674)).
- Fixed nine header-chain authority, recovery, finality, and replay flaws found by the V12
  security review. Recovery now binds durable state to the complete network policy and validates
  independent authority before it accepts full-state paths and finality witnesses
  ([#692](https://github.com/zakura-core/zakura/pull/692)).
- Header-chain disk format 4 now migrates formats 1–3 in one atomic batch. Formats 1 and 2 require
  the fixed Mainnet policy. Format 3 requires the exact configured policy digest. Migration
  authenticates the active frontier, replaces unverifiable history with one authenticated
  migration record, and preserves monotonic counters. Migration deletes orphaned version-1 body
  authority and tombstone rows
  ([#707](https://github.com/zakura-core/zakura/pull/707)).
- Header-chain finality now stores headers-only proofs in a bounded, content-addressed witness DAG.
  Each node uses its exact height and hash. Shared immutable nodes and reference counts preserve
  historical branches without rewriting the complete 1,000-header proof on each advance
  ([#707](https://github.com/zakura-core/zakura/pull/707)).
- Header-chain finality now retains the original full-state transition ID, event kind, and source
  state version. Recovery checks that provenance against the independently canonical full-state
  path. A replaced historical transition ID now fails startup
  ([#707](https://github.com/zakura-core/zakura/pull/707)).
- Header-chain recovery treats durable auxiliary outcomes as unauthenticated provenance. The VCT
  window waits for the current process to authenticate an outcome before selection or peer-failure
  attribution ([#707](https://github.com/zakura-core/zakura/pull/707)).
- Bounded the allocation for a peer-declared byte vector length, so a short message that
  declares a near-maximal length no longer forces a multi-megabyte allocation before the
  message is rejected
  ([#729](https://github.com/zakura-core/zakura/pull/729)).

## [1.2.0] - 2026-08-14

### Added

- Added the `GetBlockRange` method to the indexer gRPC service, streaming a
  height range of finalized blocks in ascending order. Blocks are served from
  the stored raw bytes instead of the per-block deserialize/re-serialize round
  trip `GetBlock` performs, so indexers can backfill finalized history without
  a request round trip per block. Serving block ranges requires building with
  the `indexer` compile-time feature; without it the method returns
  `UNIMPLEMENTED` ([#612](https://github.com/zakura-core/zakura/pull/612)).

### Changed

- Orchard Halo2 proofs verified from the mempool are no longer verified a second
  time when the block that mines them arrives. The result is cached per Orchard
  circuit era under a key that hashes the bundle's consensus encoding, its bundle
  version and the sighash, so a reused result is bit-identical to the computation
  it replaces; every other consensus check still runs at the block's own height.
  New `zakura.consensus.halo2.cache.{hit,miss,insert,evict}` counters and a
  `zakura.consensus.halo2.cache.size` gauge report the cache's behaviour
  ([#597](https://github.com/zakura-core/zakura/pull/597)).
- The generated `Indexer` gRPC service trait in the `zakura-rpc` crate has a
  new required `get_block_range` method and `GetBlockRangeStream` associated
  type, a breaking change for external implementers of the trait; `zakura-rpc`
  takes its major version bump to 7.0.0 in this PR
  ([#612](https://github.com/zakura-core/zakura/pull/612)).
- Block work and cumulative chain work are now stored at their exact 256-bit
  width, so valid hard targets are representable instead of failing conversion.
  Fork choice and the committed chain history root are unchanged for Mainnet and
  Testnet, and no database migration is required
  ([#637](https://github.com/zakura-core/zakura/pull/637)).
- The maximum-block-time activation height is now a per-network parameter.
  Configured networks and Regtest default to activating the MTP-plus-90-minutes
  rule at height 2 instead of inheriting the public Testnet height, generated
  local networks activate it after their seed chain, and Regtest accepts a
  `max_block_time_start_height` config field. Mainnet and public Testnet
  behaviour is unchanged
  ([#640](https://github.com/zakura-core/zakura/pull/640)).

### Removed

- Removed `Work::as_u128` and `PartialCumulativeWork::as_u128` from
  `zakura-chain` in favour of `as_u256`
  ([#637](https://github.com/zakura-core/zakura/pull/637)).
- Removed internal-miner stale-template cancellation until its CPU Equihash
  solver dependency is ready for release
  ([#657](https://github.com/zakura-core/zakura/pull/657)).

### Fixed

- Zakura protocol services now enforce their declared frame caps for inbound and
  outbound application frames
  ([#592](https://github.com/zakura-core/zakura/pull/592)).
- Stopped the internal miner from submitting solutions for stale templates and
  reduced stale work by cancelling between Equihash digit rounds
  ([#643](https://github.com/zakura-core/zakura/pull/643)).

### Security

- Required mutual TLS for indexer RPC listeners on non-loopback addresses,
  bounded indexer connections and streams, and rejected blocks without a
  coinbase height before state preparation
  ([#596](https://github.com/zakura-core/zakura/pull/596)).

## [1.1.1] - 2026-08-10

### Added

<!-- release-readiness: allow-patch; reason:
The added APIs and audit command are backwards compatible, and the ZIP 317
cap increase is a compatible policy adjustment.
-->

- Added the `audit-historical-treestates` subcommand, which reports whether a state
  database can rebuild the note commitment trees a verified-commitment-trees fast-synced
  node is missing, and can walk that range to rebuild and check every tree against the
  authenticated roots the node already stores
  ([#552](https://github.com/zakura-core/zakura/pull/552)).
- Added the public `NoteCommitmentTree::from_frontier` constructor to the Sapling
  and Orchard note commitment trees (Ironwood inherits it via the `ironwood::tree`
  re-export), building a tree from an already-validated frontier without
  re-appending its leaves. `parallel::batch_frontier` already returns bare
  frontiers publicly; this adds the way back in
  ([#602](https://github.com/zakura-core/zakura/pull/602)).

### Changed

- Raised Zakura's ZIP 317 block-production weight ratio cap from 4 to 10
  ([#595](https://github.com/zakura-core/zakura/pull/595)).

### Fixed

- `zakurad` no longer bans a peer for serving a block whose height is above the
  sync lookahead limit. The ban used the address of the peer that answered the
  block request, but a far-ahead height comes from whichever peer supplied that
  hash in an earlier `FindBlocks` response — usually a different peer — so an
  honest peer could be banned for correctly answering a request this node made.
  Such blocks are still dropped without restarting sync, and peers that serve
  blocks with no valid height or that fail consensus verification are still
  scored
  ([GHSA-qhr3-cvch-5fh2](https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-qhr3-cvch-5fh2)).
- Fixed read-only state opens failing against databases written by an older version, which
  made read-only tooling unable to inspect them at all. Opening read-only no longer
  requires column families the database does not have
  ([#552](https://github.com/zakura-core/zakura/pull/552)).
- Chain synchronization now downloads a peer's only unknown block hash from a short
  `FindBlocks` response, allowing nodes near the chain tip to continue advancing
  ([#576](https://github.com/zakura-core/zakura/pull/576)).

### Security

- Score and ban peers that gossip invalid blocks. `zakurad` verifies gossiped
  blocks with the block verifier router, but inbound cleanup only recognized
  errors from the semantic verifier, so every rejection from the production
  path left the advertising peer unscored and it could keep supplying invalid
  blocks over the same connection
  ([GHSA-8hh2-hrf2-cqf4](https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-8hh2-hrf2-cqf4)).
- Reject a downloaded block that builds on `zakurad`'s own chain tip but claims
  a coinbase height other than one above the tip. A V5+ coinbase `scriptSig` is
  authorizing data, so it is excluded from the block hash. That makes the height
  malleable: a peer can rewrite it in an otherwise canonical body and still
  answer the request for that hash. Such a poisoned body was previously
  discarded as a benign old block — unattributed, unscored, and not requeued —
  delaying the newest block until the next discovery round and leaving a mining
  backend issuing work on an obsolete tip. The check now runs on both block
  download paths, the syncer and block gossip. On each, the supplying peer is
  scored for a ban and the block hash is re-requested straight away under its own
  bounded retry budget, rather than waiting for the next discovery round
  ([GHSA-g95h-hw6g-pvgv](https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-g95h-hw6g-pvgv)).

## [1.1.0] - 2026-08-05

### Added

- Added the `pruneheight` field to `getblockchaininfo`, reporting the lowest
  height at and above which every block body is retained. As in `zcashd`, it is
  only present when `pruned` is true. Zakura prunes raw transaction data rather
  than whole blocks, so blocks below this height keep their headers, transaction
  IDs, and consensus state, and the genesis block is never pruned
  ([#470](https://github.com/zakura-core/zakura/pull/470)).
- Added the `getdeprecationinfo` RPC, which reports Zakura's Mainnet
  end-of-support height and an estimated halt time with a 24-hour safety
  margin. When the chain tip is unavailable, the estimate starts from the
  latest network checkpoint
  ([#494](https://github.com/zakura-core/zakura/pull/494)).

### Changed

- Changed the read-request metric label `is_pruned` to `pruning_info`, because
  the request now reports the prune height alongside the pruned flag. Dashboards
  and alerts keyed on the old label need updating
  ([#470](https://github.com/zakura-core/zakura/pull/470)).
- Changed the public `GetBlockchainInfoResponse::new()` in `zakura-rpc` to take
  a `prune_height` argument, so that downstream callers can set the new field.
  This breaks existing callers of that constructor
  ([#470](https://github.com/zakura-core/zakura/pull/470)).
- Increased the default inbound connection limit from 100 to 300 connections,
  and reduced the default outbound connection limit from 300 to 150
  connections, so peers that cannot accept inbound connections can still reach
  `zakurad` nodes
  ([#478](https://github.com/zakura-core/zakura/pull/478)).
- Increased the peer address disk cache from 75 to 300 addresses, so restarted
  nodes have more dialable peer candidates
  ([#478](https://github.com/zakura-core/zakura/pull/478)).
- Updated `rocksdb` to 0.24 (RocksDB 10.4.2), porting
  [ZcashFoundation/zebra#10922](https://github.com/ZcashFoundation/zebra/pull/10922).
  Zakura now builds with GCC 15/16 without the `CXXFLAGS="-include cstdint"`
  workaround. The bundled `librocksdb-sys` now always runs `bindgen` to
  generate its FFI bindings, so **`libclang` is required at build time** (in
  addition to `protoc` and a C++ compiler) even when linking a system RocksDB
  via `ROCKSDB_LIB_DIR`. Install `libclang-dev` (Debian/Ubuntu), `clang`
  (Arch), or the equivalent for your platform
  ([#480](https://github.com/zakura-core/zakura/pull/480)).
- `zakurad-log-filter` no longer requires GNU sed, and no longer reads the
  `GNU_SED` environment variable. Backslashes in log lines are now printed
  as-is ([#481](https://github.com/zakura-core/zakura/pull/481)).
- The first peer disk-cache write is now retried every 20 seconds until it
  succeeds, instead of waiting the full 5-minute update interval, so a
  cold-started node caches its peers soon after finding them
  ([#484](https://github.com/zakura-core/zakura/pull/484)).
- Raised `zakura-rpc` to 6.0.0 for its breaking public API changes, including
  the new required `Rpc::get_deprecation_info` trait method and the
  `GetBlockchainInfoResponse::new` signature change from #470
  ([#494](https://github.com/zakura-core/zakura/pull/494)).
- Documented the public `zakura-state` pruning API changes from #470:
  `ReadRequest::IsPruned` and `ReadResponse::IsPruned(bool)` were replaced by
  `ReadRequest::PruningInfo` and a structured `ReadResponse::PruningInfo`.
  Downstream callers must update their request and response matching
  ([#494](https://github.com/zakura-core/zakura/pull/494)).
- Disabled the unused non-TOML format backends (YAML, JSON, JSON5, RON, INI)
  of the `config` crate, removing their dependency trees from the build.
  Configuration file and environment-variable handling are unaffected
  ([#504](https://github.com/zakura-core/zakura/pull/504)).
- Rustdoc pages for the library crates now show the Zakura logo and favicon
  instead of upstream Zebra branding
  ([#510](https://github.com/zakura-core/zakura/pull/510)).
- Apply batched peer misbehavior scores to the address book every five seconds
  instead of every 30 seconds, so threshold bans become visible to the
  listener and peer set promptly
  ([#428](https://github.com/zakura-core/zakura/pull/428)).
- A Mainnet database written by the original verified-commitment-trees fast sync (VCT-synced and
  below database format version 28.0.1) is now rejected at startup instead of being repaired in
  place. Such a database is missing the historical Sprout anchors needed to verify JoinSplits
  that spend a historical Sprout root, and the repair that used to backfill them has been
  removed. Discard the database and resync, or restore a snapshot taken with a current release
  ([#533](https://github.com/zakura-core/zakura/pull/533)).
- Replaced the `StateInitError::VctSproutHistoryRepairRequired` and
  `::VctSproutHistoryRepairInvalid` variants with a single `::VctSproutHistoryUnrepairable`
  ([#533](https://github.com/zakura-core/zakura/pull/533)).
- Logged the outbound replenishment target, connection limit, and remaining dial
  budget at info once per peer crawl interval. Release builds compile debug
  records out, so this accounting could not be read on a deployed node, and a
  node that has stopped replenishing was indistinguishable from one that has
  enough peers ([#506](https://github.com/zakura-core/zakura/pull/506)).
- `zakurad` now shares a native discovery record with other peers only after it
  confirms that record's owner directly, either through a first-party discovery
  exchange with the owner or a successful dial. Records learned second-hand from
  another peer still serve as local dial hints, so bootstrap reach is unchanged
  ([#558](https://github.com/zakura-core/zakura/pull/558)).
- Native discovery answers a peer's `GetPeers` request from a bounded per-peer
  record set that is stable for a ten-minute window. Repeated requests from one
  peer, however they vary their limits, service filters, or exclusion lists, no
  longer walk further through the local discovery book
  ([#558](https://github.com/zakura-core/zakura/pull/558)).
- Extended the end-of-support window from 18 to 40 days after the estimated
  release height, so Mainnet nodes from this release halt at height 3,484,507
  (~2026-09-15) instead of ~2026-08-24. Upgrade warnings keep their three-day
  lead and begin ~2026-09-12
  ([#575](https://github.com/zakura-core/zakura/pull/575)).

### Removed

- Removed the `zakurad validate-vct-sprout-history` subcommand and the embedded VCT
  Sprout-history repair artifact it audited. The forward fix that stops new databases from
  missing historical Sprout anchors shipped long ago, so the 71 MB embedded artifact and its
  replay migration no longer earn their place
  ([#533](https://github.com/zakura-core/zakura/pull/533)).
- Removed the `zakura-state` public API that existed only to build and audit that artifact:
  `generate_mainnet_from_archive`, `GeneratorError`, `validate_vct_sprout_history`,
  `VctSproutHistoryValidationSummary`, and `VctSproutHistoryValidationError`
  ([#533](https://github.com/zakura-core/zakura/pull/533)).

### Fixed

- Fixed `getblockchaininfo` reporting `pruned: false` on a node configured with
  `storage_mode.pruned` until it first deleted block data, which took at least
  10,000 blocks on Mainnet and Testnet and longer when pruning was enabled on an
  existing archive database. As in `zcashd`, the field now reports whether blocks
  are subject to pruning, not whether any block has been deleted yet. Databases
  that had already pruned were unaffected
  ([#470](https://github.com/zakura-core/zakura/pull/470)).
- Fixed a queued-block index leak where dequeuing one fork sibling un-indexed
  another block at the same height, preventing it from being pruned and leaking
  entries in the block queue and its known-UTXO cache
  ([#483](https://github.com/zakura-core/zakura/pull/483)).
- Reject noncanonical Orchard and Ironwood proof sizes while parsing V5 and V6
  transactions, and ban peers that send these malformed transactions
  ([#410](https://github.com/zakura-core/zakura/pull/410)).
- Indexer gRPC tip and mempool subscriptions now apply backpressure with a
  60-second send timeout instead of being dropped the moment their buffer
  fills, so a briefly slow consumer no longer triggers rapid re-subscribe
  cycles ([#486](https://github.com/zakura-core/zakura/pull/486)).
- Prevent mined-block broadcasts from waiting for peers that disconnected while unavailable
  ([#497](https://github.com/zakura-core/zakura/pull/497)).
- Unknown peer message commands are now escaped before they are written to the
  log, so control characters sent by a peer can no longer alter log output
  ([#513](https://github.com/zakura-core/zakura/pull/513)).
- Fixed Zakura's P2P user agent so every transport mode advertises the
  `zakurad` release version without an internal networking crate version
  ([#524](https://github.com/zakura-core/zakura/pull/524)).
- Fixed `z_gettreestate` returning a JSON `null` treestate, and `z_getsubtreesbyindex`
  returning an empty list, for heights a verified-commitment-trees fast-synced node has no
  data for. Clients following the lightwalletd contract read an absent treestate as the
  _empty_ tree, so a wallet could derive a birthday anchor asserting an empty commitment
  tree deep in the chain with no error raised. Both now return a typed archive-mode error,
  and verbose `getblock`/`getblockheader` preserve that explanation rather than reporting
  bare "missing Orchard tree" and "missing Sapling tree" errors, respectively. Subtree errors
  also report whether this node has determined that it will never hold the data, or has not yet
  reached the handoff needed to decide
  ([#534](https://github.com/zakura-core/zakura/pull/534)).
- Restored outbound peer replenishment to the configured peer set size. The
  crawler's per-interval dial budget targeted a share of the outbound
  connection limit, so halving that limit in
  [#478](https://github.com/zakura-core/zakura/pull/478) also halved the
  steady-state outbound peer count. Nodes now dial toward 80% of
  `peerset_initial_target_size`, bounded by the outbound connection limit
  ([#506](https://github.com/zakura-core/zakura/pull/506)).

### Security

- Ban peers that directly serve blocks with contextual consensus violations,
  without blaming peers for invalid ancestors
  ([#330](https://github.com/zakura-core/zakura/pull/330)).
- `zakurad-log-filter` no longer runs log text as a shell command. Previously a
  log line containing a single quote could execute arbitrary commands as the
  user running the filter
  ([#481](https://github.com/zakura-core/zakura/pull/481)).
- Removed the unmaintained `structopt` (RUSTSEC-2022-0104) and
  `rustls-pemfile` (RUSTSEC-2025-0134) dependencies and their advisory-flagged
  transitive trees (`ansi_term`, `atty`, `proc-macro-error`), migrating the
  `zakura-checkpoints` CLI to clap 4 and RPC TLS PEM parsing to
  `rustls-pki-types`. Command-line flags and TLS certificate/key file handling
  are unchanged
  ([#504](https://github.com/zakura-core/zakura/pull/504)).
- CI now verifies the `doctl` and `rustup-init` binaries it downloads against
  pinned upstream SHA-256 checksums before executing them
  ([#504](https://github.com/zakura-core/zakura/pull/504)).

## [1.0.5] - 2026-07-27

### Changed

- Improved address-book metric collection performance, which was surprisingly
  active in CPU profiles
  ([#451](https://github.com/zakura-core/zakura/pull/451)).
- Increased the number of peers returned in refreshed `GetAddr` responses from
  approximately one quarter to one half of eligible address-book entries
  ([#458](https://github.com/zakura-core/zakura/pull/458)).
- Restored the legacy `FindBlocks` compatibility behavior while additional
  peer-response and chain-head edge cases are validated
  ([#459](https://github.com/zakura-core/zakura/pull/459)).

### Fixed

- Prevent banned peer addresses from blocking outbound reconnections
  ([#439](https://github.com/zakura-core/zakura/pull/439)).
- Fixed legacy genesis sync livelocking at height 0. Reverted the pruned-peer
  block-routing filter from
  [#440](https://github.com/zakura-core/zakura/pull/440), which failed
  historical block requests with a `NoReadyPeers` error whenever no ready peer
  advertised `NODE_NETWORK` — including under ordinary peer-set saturation. The
  syncer treats that error as fatal, so every sync round was aborted about a
  millisecond after dispatch and its in-flight downloads discarded
  ([#448](https://github.com/zakura-core/zakura/pull/448)).
- Avoid duplicate block advertisements when a mined-block notification and the
  committed-tip fallback become ready together
  ([#450](https://github.com/zakura-core/zakura/pull/450)).
- Fixed legacy block sync stalling when a peer advertises only one new block
  at the chain head
  ([#452](https://github.com/zakura-core/zakura/pull/452)).
- Replenish legacy outbound peers during periodic crawls when fewer than 27%
  of the configured outbound connection slots are active
  ([#462](https://github.com/zakura-core/zakura/pull/462)).
- Fixed Mainnet genesis VCT sync failing closed at the handoff height by serving
  embedded frontier roots from `PeerSource` when no authenticated DB root exists
  at that height
  ([#464](https://github.com/zakura-core/zakura/pull/464)).
- Fixed Prometheus cardinality growth for `zakura.net.connection.state` by
  aggregating live connections by command instead of retaining historical
  per-peer address series
  ([#467](https://github.com/zakura-core/zakura/pull/467)).
- Extended the legacy syncer's near-tip stall grace from approximately 6
  minutes to 20 minutes, reducing unnecessary peer disconnects during ordinary
  block-time variance and propagation delay
  ([#469](https://github.com/zakura-core/zakura/pull/469)).
- Credit outbound peer replenishment demand when a failed dial restores
  channel demand, so poor connectivity does not double-spend the timer budget
  ([#474](https://github.com/zakura-core/zakura/pull/474)).

## [1.0.4] - 2026-07-25

### Added

- Added `checkpoint.duplicate.newer_request` to count in-queue same-hash
  replacements at the checkpoint verifier
  ([#423](https://github.com/zakura-core/zakura/pull/423)).

### Changed

- Flush partial cryptographic verification batches at semantic block boundaries,
  avoiding the global 100 ms batch delay during block execution when the
  boundary signal succeeds
  ([#417](https://github.com/zakura-core/zakura/pull/417)).

### Removed

- Removed the obsolete `block-template-to-proposal` and `search-issue-refs`
  binaries and the `search-issue-refs`, `regex`, and `reqwest` Cargo feature
  flags in `zakura-utils` 2.0.0
  ([#406](https://github.com/zakura-core/zakura/pull/406)).
- Removed the experimental embedded Elasticsearch exporter. If you use this
  feature, please contact the Zakura maintainers so we can prioritize a safer,
  external indexing API around your requirements
  ([#409](https://github.com/zakura-core/zakura/pull/409)).

### Fixed

- Re-admit block-sync peers when a no-progress park expires instead of leaving
  the connection without a block-sync session until reconnect, and keep a
  healthy connection owned across the transport's stream-reopen backoff so a
  finished discovery exchange cannot close it mid-gap
  ([#166](https://github.com/zakura-core/zakura/pull/166)).
- Harden the stream-reopen paths against teardown races: legacy-gossip session
  removal is scoped to the exact stream session (and gossip connections now stay
  owned across reopen gaps), block-sync park admission is atomic with the
  routine's park write so an in-flight cooldown is never silently bypassed and a
  dead connection can no longer record one, and header-sync gap claims survive
  the reactor's stale post-disconnect peer snapshot
  ([#166](https://github.com/zakura-core/zakura/pull/166)).
- Bound the stream-reopen loops against unresponsive peers: a block-sync stream
  EOF now parks or disconnects the peer like a liveness stall whenever
  block-progress liveness is still armed — including after per-request timeouts
  already drained the outstanding set — discovery sessions retire after
  repeated silent or broken exchanges instead of reopening forever,
  legacy-gossip reopen churn from zero-frame sessions is capped, and header-sync
  reopen waits target the reactor's real advisory-backoff expiry
  ([#166](https://github.com/zakura-core/zakura/pull/166)).
- Let native Zakura peer sets converge beyond bootstrap nodes by advertising
  reachable addresses, safely dialing valid gossiped discovery records, and
  applying discovery IP safety and connection limits consistently across IPv4
  transition encodings
  ([#373](https://github.com/zakura-core/zakura/pull/373)).
- Scope discovery cleanup and shared-connection ownership to the exact admitted
  peer session to prevent stale teardown and unintended service disconnects
  ([#374](https://github.com/zakura-core/zakura/pull/374)).
- Refresh long-lived discovery sessions before service summaries expire and
  remove service membership derived from expired signed records
  ([#375](https://github.com/zakura-core/zakura/pull/375)).
- Fixed VCT fast-sync handoffs after a restart from writing duplicate note
  commitment trees that prevented the database from reopening
  ([#401](https://github.com/zakura-core/zakura/pull/401)).
- Fixed a checkpoint-sync stall where benign duplicate block resubmits
  (`NewerRequest`) rewound verifier progress behind an already-verified
  checkpoint and left a permanent queue gap
  ([#423](https://github.com/zakura-core/zakura/pull/423)).
- Prevent configured local zcashd-compat sidecars from starving behind a
  saturated public legacy accept backlog by draining queued connections in
  bounded, paced bursts and immediately handshaking accepted sidecars
  ([#426](https://github.com/zakura-core/zakura/pull/426)).
- Prevented Zakura header sync from stalling when a verified full-block tip is
  not yet available as a durable header-range anchor
  ([#427](https://github.com/zakura-core/zakura/pull/427)).
- Fixed VCT checkpoint sync stalling immediately below the final checkpoint
  by automatically recovering a missing terminal header witness at runtime
  ([#432](https://github.com/zakura-core/zakura/pull/432)).
- Prevented Zakura block sync from permanently stalling when a needed height
  left the work queue while a higher height stayed claimed, which pinned the
  block download floor and grew the reorder buffer without bound
  ([#435](https://github.com/zakura-core/zakura/pull/435)).
- Prevented Zakura header sync from livelocking or stalling root authentication
  when durable reanchors discarded in-flight work or left fallback ranges
  disconnected from the authenticated frontier
  ([#438](https://github.com/zakura-core/zakura/pull/438)).
- Avoided initial-sync delays from requesting historical block bodies from
  pruned peers that do not advertise `NODE_NETWORK`
  ([#440](https://github.com/zakura-core/zakura/pull/440)).

### Security

- Authenticate peer-supplied VCT commitment roots against checkpoint-covered
  canonical headers before persisting or serving them, and delete unauthenticated
  roots from existing databases during the state format upgrade
  ([#352](https://github.com/zakura-core/zakura/pull/352)).
- Reject locator hashes echoed inside legacy tip-extension responses
  ([#372](https://github.com/zakura-core/zakura/pull/372)).
- Harden the native discovery candidate dialer against untrusted gossip: charge
  each dialed connection to the network path iroh actually confirms (so a record
  cannot escape the per-IP connection cap by listing a decoy address first),
  scope dial-failure backoff to `(node_id, ip)` instead of IP alone (so a signed
  record cannot back an honest peer's IP off for every candidate that shares it),
  and reject RFC 5737 / RFC 3849 documentation ranges as dial targets
  ([#373](https://github.com/zakura-core/zakura/pull/373)).

## [1.0.3] - 2026-07-22

### Added

- Add an offline Mainnet checkpoint and VCT frontier export mode to
  `zakura-checkpoints`, and a committed provenance record
  (`vct/mainnet-vct-manifest.json`) that CI verifies against the embedded
  checkpoint list and frontier on every PR. Groundwork for automated
  release-state updates
  ([#261](https://github.com/zakura-core/zakura/pull/261)).
- Automate Mainnet checkpoint and VCT frontier refreshes: the
  `update-release-state.yml` workflow imports digest-verified publisher bundles
  from R2 into reviewable draft PRs, and `make pre-release` now verifies the
  committed checkpoint/frontier/provenance coupling (rejecting pre-pipeline
  bootstrap state unless explicitly overridden)
  ([#262](https://github.com/zakura-core/zakura/pull/262)).
- Add `mempool::Request::TakePendingGossipTransactionIds` for bounded,
  atomic draining of transaction IDs awaiting peer advertisement
  ([#64](https://github.com/zakura-core/zakura/pull/64)).

### Changed

- Update the embedded zcashd-compat binary and default split-container image to
  valargroup/zcashd v1.1.0
  ([#319](https://github.com/zakura-core/zakura/pull/319)).
- Hardened the hotfix release checklist and process documentation from the
  first hotfix-path release's findings
  (see [docs/security-hotfix-release.md](docs/security-hotfix-release.md)).

### Removed

- Removed unused public `zakura-chain` errors, constants, and helper methods
  ([#361](https://github.com/zakura-core/zakura/pull/361)).

### Fixed

- Re-admit deferred or ended ordered service streams on existing healthy
  connections. Block sync resumes after no-progress cooldowns when body work
  exists, header sync wakes when advisory backoff expires, retry scheduling is
  bounded, and negotiated streams respect aggregate inbound queue limits
  ([#166](https://github.com/zakura-core/zakura/pull/166)).
- Treat IPv4 and IPv4-mapped IPv6 peer addresses as the same address when
  enforcing bans, inbound rate limits, and per-IP connection limits, preventing
  peers from bypassing them through the alternate representation
  ([#238](https://github.com/zakura-core/zakura/pull/238),
  [#314](https://github.com/zakura-core/zakura/pull/314)).
- Prevent RPC read-secondary synchronization races, stale stream retries, and
  finalized-state gaps from interrupting RPC and indexer availability
  ([#118](https://github.com/zakura-core/zakura/pull/118)).
- Keep valid internal-miner work running across mempool-only block template
  updates ([#226](https://github.com/zakura-core/zakura/pull/226)).
- Honor `disable_pow = true` during native header sync on configured Testnets,
  matching semantic and checkpoint block verification
  ([#289](https://github.com/zakura-core/zakura/pull/289)).
- Make retained peer-ban insertion and eviction O(1) rather than O(N),
  preventing ban-list maintenance from slowing as the 20,000-IP bound fills
  ([#286](https://github.com/zakura-core/zakura/pull/286)).
- Stop the experimental dummy CPU miner from continuing to use a stale block
  template after template generation fails
  ([#333](https://github.com/zakura-core/zakura/pull/333)).
- Replace outdated Zebra branding in Zakura logs, errors, RPC responses, CLI
  help, and operator tooling
  ([#335](https://github.com/zakura-core/zakura/pull/335)).
- Stop advertising dependent transactions after their expired parent is removed
  from the mempool
  ([#342](https://github.com/zakura-core/zakura/pull/342)).
- Fixed test log capture racing the process-wide tracing subscriber, which
  could corrupt span bookkeeping in `zakurad` test binaries; `zakura-test` now
  provides a `log_capture` module that captures messages from its shared
  subscriber ([#332](https://github.com/zakura-core/zakura/pull/332)).
- Kept verbose block-header metadata bound to the resolved block across chain
  reorganizations
  ([#328](https://github.com/zakura-core/zakura/pull/328)).
- Preserve transaction advertisements when the mempool gossip task lags its
  notification channel
  ([#64](https://github.com/zakura-core/zakura/pull/64)).

### Security

- Reject malformed legacy block-discovery responses instead of allowing them
  to disrupt the active sync attempt
  ([#355](https://github.com/zakura-core/zakura/pull/355)).
- Allow chain synchronization to immediately retry an honest block body after
  rejecting a body with the same header hash, without waiting for another state
  request to trigger cleanup
  ([GHSA-8gxx-hc65-vv82](https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-8gxx-hc65-vv82)).

## [1.0.2] - 2026-07-20

### Added

- Add an opt-in `network.expose_peer_addresses` setting for unredacted legacy
  peer address labels in peer activity logs and metrics
  ([#258](https://github.com/zakura-core/zakura/pull/258)).
- Add structured legacy peer request traces that attribute `FindBlocks` hash
  announcements and block download outcomes to privacy-preserving peer IDs,
  including exact-inventory versus speculative routing and the peer's
  self-reported handshake height
  ([#275](https://github.com/zakura-core/zakura/pull/275)).
- Diagnose requests for pruned block bodies with the block height, hash, and
  configured retention, rate limited to once per minute
  ([#279](https://github.com/zakura-core/zakura/pull/279)).
- Add a configurable 250,000-byte default maximum for individual mempool
  transactions. Larger transactions are rejected before semantic and contextual
  verification without penalizing peers, and the policy does not affect block
  validation ([#255](https://github.com/zakura-core/zakura/pull/255)).
- Add `zakurad validate-vct-sprout-history` to audit repaired historical
  Sprout anchors in archive or pruned Mainnet state databases
  ([#247](https://github.com/zakura-core/zakura/pull/247),
  [#251](https://github.com/zakura-core/zakura/pull/251)).

### Changed

- Reuse transaction-wide transparent signature hash components across input
  checks instead of hashing them again for every signature
  ([#281](https://github.com/zakura-core/zakura/pull/281)).
- Reject transactions that do not meet ZIP-317 mempool fee policy before
  running script and proof checks. Block validation is unchanged
  ([#263](https://github.com/zakura-core/zakura/pull/263)).
- Parse the bundled Sapling proving parameters once per process and reuse the
  shared prover, instead of re-parsing the parameters on every
  `getblocktemplate` refresh
  ([#291](https://github.com/zakura-core/zakura/pull/291)).
- Maintain mempool metric totals incrementally instead of rescanning the full
  mempool after every insertion or removal
  ([#268](https://github.com/zakura-core/zakura/pull/268)).
- Point snapshot links and benchmark defaults at the Zakura snapshot service
  ([#276](https://github.com/zakura-core/zakura/pull/276)).
- Source the embedded Mainnet VCT Sprout-history repair artifact from
  exact-versioned crates.io packages instead of storing its large source
  bytes in the Zakura repository, and reuse one validated decode throughout
  startup repair ([#259](https://github.com/zakura-core/zakura/pull/259)).
- Update the embedded zcashd-compat binary and default split-container image to
  valargroup/zcashd v1.0.1
  ([#245](https://github.com/zakura-core/zakura/pull/245)).
- Header sync now schedules only forward ranges from the durable verified block
  tip. Startup rejects configured anchors above that base, and no longer
  backfills headers below a checkpoint anchor
  ([#227](https://github.com/zakura-core/zakura/pull/227)).

### Fixed

- Use the consensus proof-of-work limit for early-chain header validation at
  height 17 ([#220](https://github.com/zakura-core/zakura/pull/220)).
- Advertise `NODE_NETWORK` to a supervised zcashd-compat sidecar even when
  Zakura uses pruned storage
  ([#270](https://github.com/zakura-core/zakura/pull/270)).
- Report invalid mempool scripts as script verification errors
  ([#265](https://github.com/zakura-core/zakura/pull/265)).
- Honor an explicit embedded zcashd-compat source selection even when a stale
  local binary path remains configured
  ([#271](https://github.com/zakura-core/zakura/pull/271)).
- Shut down a managed zcashd-compat process before Zakura exits on SIGINT or
  SIGTERM ([#274](https://github.com/zakura-core/zakura/pull/274)).
- Stop pruned nodes from returning retained chain-index hashes through legacy
  `getblocks` when the corresponding block bodies are no longer serveable
  ([#275](https://github.com/zakura-core/zakura/pull/275)).
- Enable all legacy wallet features by default for supervised zcashd-compat
  processes, while allowing `-allowdeprecated=none` to disable them all
  ([#278](https://github.com/zakura-core/zakura/pull/278)).
- Avoid penalizing peers that relay NU6.2 branch-ID transactions during the
  first 40 heights after NU6.3 activation, while keeping consensus validation
  strict ([#273](https://github.com/zakura-core/zakura/pull/273)).
- Preserve failed shielded proof and signature verification errors so invalid
  transactions receive the existing mempool peer misbehavior score
  ([#283](https://github.com/zakura-core/zakura/pull/283)).
- Ban peers that send mempool transactions with invalid Orchard or Ironwood
  proof sizes ([#285](https://github.com/zakura-core/zakura/pull/285)).
- Database format upgrades now finish before startup exposes the finalized
  state database; only configured periodic format checks continue in the
  background ([#240](https://github.com/zakura-core/zakura/pull/240)).
- Preserve Sprout note-commitment history during fresh verified-commitment-tree
  fast sync, so later JoinSplit spends can use historical anchors. Affected
  Mainnet databases that previously ran v2 p2p + fast mode require repair at
  startup from a reviewed trusted artifact, snapshot redownload, or genesis
  resync ([#239](https://github.com/zakura-core/zakura/pull/239),
  [#244](https://github.com/zakura-core/zakura/pull/244),
  [#259](https://github.com/zakura-core/zakura/pull/259)).
- Deliver mined/submitted block gossip to peers that were momentarily unready
  when the block was advertised. A block broadcast via `AdvertiseBlockToAll`
  queued a re-send for unready peers, but the queued send future was dropped
  before the connection wrote the `inv`, so the connection treated the request
  as canceled and silently skipped it. Because a zcashd-compat sidecar follows a
  single upstream and learns the tip only from block `inv`s, it could then stall.
  The queued send now runs to completion. Only local mining paths (regtest, e2e,
  and local-mining deployments) exercise `AdvertiseBlockToAll`; standard
  following nodes advertise network blocks via `AdvertiseBlock` and are
  unaffected ([#236](https://github.com/zakura-core/zakura/pull/236)).
- Deliver committed-tip block gossip to configured zcashd-compat sidecar peers
  even when they are momentarily unready. The "always include sidecars" carve-out
  in block broadcasts only covered ready peers, so a sidecar that was unready when
  a block was gossiped was skipped; because it follows a single upstream and
  learns the tip only from block `inv`s, it then stalled until a later gossip
  coincided with a ready service. The latest hash is now queued for an unready
  sidecar and delivered once it is ready again, bounding the stall to one
  readiness cycle ([#231](https://github.com/zakura-core/zakura/pull/231)).
- The inbound-overload protection no longer disconnects operator-configured
  block-gossip / zcashd-compat sidecar peers. When such a peer's own getdata /
  getheaders overloaded or timed out the inbound service, the random
  connection-drop (probability 0.05→0.5) could sever the very peer this node
  feeds, and the one-connection-per-IP reconnect refusal could stretch that into
  a multi-second blackout. Configured sidecars are now exempt from the drop —
  their requests are still shed for backpressure, but the connection is not
  closed. Every other peer's denial-of-service protection is unchanged
  ([#242](https://github.com/zakura-core/zakura/pull/242)).

### Security

- Prevent a peer from stalling chain synchronization by delivering a rejected
  block body that shares its header hash with a later valid block
  ([GHSA-8gxx-hc65-vv82](https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-8gxx-hc65-vv82)).

## [1.0.1] - 2026-07-17

### Added

- Deterministic attributed-memory accounting for decoded blocks in the
  block-sync pipeline, with per-decode histograms and active-pipeline gauges
  ([#159](https://github.com/zakura-core/zakura/pull/159)).

### Changed

- Zakura v1.0.1 remains supported through the expected Ironwood activation
  (height 3,428,143, ~2026-07-28) and halts one week after it: the
  end-of-support window widens from 7 to 18 days after the estimated release
  height ([#234](https://github.com/zakura-core/zakura/pull/234)).
- Block-sync now keeps its apply backlog in serialized wire form and decodes
  bodies only for the verifier submission window, so decoded memory is bounded
  regardless of backlog depth. Admission accounting charges serialized pools at
  wire size, and the default look-ahead budget is a 1.5 GiB memory target:
  initial-sync memory no longer grows with block era
  ([#190](https://github.com/zakura-core/zakura/pull/190)). The
  `MALLOC_ARENA_MAX` mitigation from
  [#148](https://github.com/zakura-core/zakura/pull/148) remains as the
  complementary allocator-retention layer.

### Fixed

- Prevent initial sync from stalling at checkpoint boundaries by refilling the
  verifier submission window after stale apply completions
  ([#215](https://github.com/zakura-core/zakura/pull/215)).
- Header sync now keeps timed-out ranges in a bounded, single-owner work queue,
  retries them indefinitely with short peer-local avoidance, and commits
  pipelined responses in height order
  ([#138](https://github.com/zakura-core/zakura/pull/138)).
- Stop header-sync maintenance from repeatedly waking on a stale VCT repair
  retry deadline while the repair request is still in flight, and honor the
  configured status refresh interval from startup
  ([#218](https://github.com/zakura-core/zakura/pull/218)).
- Pruned finalized blocks remain visible to chain-identity queries, including peer
  block-hash responses and RPC confirmation lookups, after their bodies are removed
  ([#133](https://github.com/zakura-core/zakura/pull/133)).
- Stop pruned nodes from serving fabricated zero transaction counts and auth-data
  roots when a historical block body is unavailable during Zakura header sync
  ([#133](https://github.com/zakura-core/zakura/pull/133)).
- Bind VCT prevalidation reuse to the block's height, canonical hash, and
  authorizing-data root, and reject cached same-block bodies with altered
  authorizing data as permanently invalid instead of parking them for retry
  ([#208](https://github.com/zakura-core/zakura/pull/208)).
- Source VCT successor witnesses only from contextually validated headers and
  their persisted authorizing-data roots, so a buffered block body with altered
  authorizing data can no longer evict a valid supplied root and stall header
  sync ([#212](https://github.com/zakura-core/zakura/pull/212)).
- Serve `BlockRoots` responses for every requested finalized height, including
  heights whose blocks added no Sapling commitments, so header sync no longer
  stalls on false coverage gaps
  ([#202](https://github.com/zakura-core/zakura/pull/202)).
- Invalidating a block at a chain's non-finalized root now removes every fork
  built on that block, not just the chain with the matching tip
  ([#202](https://github.com/zakura-core/zakura/pull/202)).
- Reject Mainnet-shaped Equihash solutions on Regtest: each network now accepts
  only its own Equihash parameter variant, matching zcashd
  ([#202](https://github.com/zakura-core/zakura/pull/202)).
- Generated local-genesis networks activating NU6.1 or later now satisfy the
  one-time lockbox disbursement rule instead of rejecting every possible
  activation block ([#202](https://github.com/zakura-core/zakura/pull/202)).
- Reject oversized `FindBlocks` responses before they enter the syncer's
  discovered-hash reserve ([#207](https://github.com/zakura-core/zakura/pull/207)).
- Build the verbose `getrawmempool` transaction-ID index once per response
  instead of once per mempool transaction, removing quadratic work from large
  mempools ([#203](https://github.com/zakura-core/zakura/pull/203)).
- Weight Sapling batch verification by spend and output proof count rather than
  bundle count, so batch limits bound the actual Groth16 verification work
  submitted to one blocking task
  ([#150](https://github.com/zakura-core/zakura/pull/150)).

### Security

- Validate transparent spends without cloning the block's spent UTXO set for
  every transaction, removing quadratic work that let a specially crafted
  block stall block validation for nearly a minute on fast hardware
  ([GHSA-4g24-549m-hp75](https://github.com/zakura-core/zakura/security/advisories/GHSA-4g24-549m-hp75)).
- Attribute transactions pushed directly by a peer to that peer when they fail
  verification, so peers sending consensus-invalid transactions — including
  transactions with invalid proofs that poison batched proof verification and
  force repeated, expensive fallback verification — are now misbehavior-scored
  and banned instead of degrading block validation unidentified
  ([GHSA-g7c4-2w6c-cr3r](https://github.com/zakura-core/zakura/security/advisories/GHSA-g7c4-2w6c-cr3r)).
- Reserve the serialized block header, transaction count, and maximum
  pool-modified coinbase size when selecting mempool transactions for
  `getblocktemplate`, so an adversary can no longer provoke templates that
  violate the consensus block size limit and stall mining on a targeted node
  ([GHSA-95m2-vx53-v2jw](https://github.com/zakura-core/zakura/security/advisories/GHSA-95m2-vx53-v2jw)).

## [1.0.0] - 2026-07-15

Initial release of Zakura.

Zakura is a fork of the Zcash Foundation's
[Zebra](https://github.com/ZcashFoundation/zebra), forked at Zebra v5.0.0. For
the history of this codebase before the fork, see
[upstream's CHANGELOG](https://github.com/ZcashFoundation/zebra/blob/main/CHANGELOG.md).

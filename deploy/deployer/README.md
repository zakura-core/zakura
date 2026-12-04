# zakurad deploy tool

A small, dependency-free operator tool to build `zakurad` from a per-node commit,
distribute it to a fleet over SSH, run it as a systemd service that logs to a
deterministic file, and pull those logs back by node name.

It uses a build → scp → install-with-`.bak`-backup → `systemctl restart` →
rollback pattern generalized to a dynamic multi-node config.

## Requirements

- Python 3.11+ (uses the stdlib `tomllib`; no third-party packages).
- A working SSH key for every node's `ssh_string` (key-based auth; the tool runs
  ssh in `BatchMode`, so password prompts are not supported).
- A local Rust toolchain and the normal workspace build dependencies to build
  `zakurad`. Builds run on this host; the resulting binary is copied to every
  node, so nodes must share the build host's architecture and a compatible glibc
  (DigitalOcean Ubuntu x86_64 droplets do).

## Config

Copy `nodes.example.toml` to `nodes.toml` and edit. Each `[[nodes]]` entry needs:

- `name` — used for `--node` selection and `logs/<name>.log`.
- `ssh_string` — the ssh/scp destination, e.g. `root@203.0.113.10`.
- `commit` — branch, tag, or SHA to build from (must be fetched locally).

`[defaults]` supplies fleet-wide values (service name, paths, network, ssh
`port`); any field can be overridden per node. `nodes.toml` is gitignored.

Two optional keys turn on the node's observability endpoints, which the status
dashboard reads over its own ssh probe:

- `metrics_endpoint` — renders `[metrics] endpoint_addr`, the Prometheus
  `/metrics` exporter.
- `health_listen_addr` — renders `[health] listen_addr`, serving `/healthy` and
  `/ready`.

Both are unauthenticated, so bind them to loopback. `zakurad` panics if either
address is already in use, so check the port on the node before enabling one.
Neither is rendered on a fleet running `manage_config = false`.

## Commands

```bash
cd deploy/deployer

# Build each unique commit into .build-cache/zakurad-<sha> (reused if present).
python3 deploy.py build  --config nodes.toml

# Build-if-needed, distribute, install the unit, restart. Parallel; rolls back
# a node to <bin_path>.bak if its restart fails. Non-zero exit if any node fails.
python3 deploy.py deploy --config nodes.toml
python3 deploy.py deploy --config nodes.toml --node node-a   # one node
python3 deploy.py deploy --config nodes.toml --no-restart    # stage only

# Service state + version per node.
python3 deploy.py status --config nodes.toml

# Pull logs (deterministic log_file from the rendered config).
python3 deploy.py logs fetch  --config nodes.toml              # -> logs/<name>.log
python3 deploy.py logs fetch  --config nodes.toml --lines 2000 # last N lines only
python3 deploy.py logs follow --config nodes.toml --node node-a
```

## GitHub Actions testnet fleet deploy

`.github/workflows/zakura-testnet-deploy.yml` runs this deployer on a Linux x86_64
self-hosted runner, expected to be `zakura-testnet-1` with the
`zakura-testnet-deployer` label. The runner builds the native `zakurad` binary and
then deploys it to:

- `zakura-testnet-1` — `root@167.99.103.111`
- `zakura-testnet-eu` — `root@164.92.209.78`
- `zakura-testnet-as` — `root@206.189.148.0`

All three nodes are systemd-managed `zakurad.service` nodes.

One-time runner bootstrap from an operator machine with SSH access and CI
credentials in `~/agents-env`:

```bash
cd deploy/deployer
./testnet/bootstrap-zakura-testnet-runner.sh
```

Useful overrides:

```bash
ENV_FILE=~/agents-env ./testnet/bootstrap-zakura-testnet-runner.sh
FORCE_REGISTER=1 ./testnet/bootstrap-zakura-testnet-runner.sh
RUNNER_SSH=root@167.99.103.111 ./testnet/bootstrap-zakura-testnet-runner.sh
```

The workflow is manual (`workflow_dispatch`). Inputs:

- `ref` — branch, tag, or SHA to build and deploy, default `main`.
- `force_rebuild` — pass `--force` to rebuild the cached binary.
- `no_restart` — stage binary/config/unit without restarting, default `false`.
- `p2p_stack` — optionally override the selected node with `dual`, `zakura`, or
  `legacy`. The default `auto` preserves the fleet's dual-stack role.
- `mempool_implementation` — optionally put the selected node on `default`,
  `classic` or `core`. The default `auto` leaves it on zakurad's default.
- `tx_relay` — turn on `[network.zakura.tx_relay]` for the selected node. The
  deployer refuses it unless the node runs the `core` pool on a `dual` or
  `zakura` stack, since zakurad would otherwise leave it off without saying so.
- `setup` — optionally put the selected node on `legacy` (legacy P2P and the
  classic pool) or `v2` (dual P2P, the pool core and tx-relay), for comparing
  pools on real peers. The default `auto` keeps the fleet's setup, and
  deploying a node with `auto` again restores it. It can't be combined with
  `p2p_stack`, `mempool_implementation` or `tx_relay`.
- `header_sync_trace` — write structured canary traces under
  `/mnt/data/traces/header-chain-canary`; defaults to `false`.
- `node` — optional deployer node name; blank deploys the whole fleet.

Explicit `p2p_stack`, `mempool_implementation` or `setup` overrides,
`tx_relay = true` and `header_sync_trace = true` require an explicit `node`,
preventing canary settings from being applied fleet-wide.

The generated CI config uses Testnet ports, public RPC at `0.0.0.0:18232`, and
explicitly sets `vct_fast_sync = false`, which keeps checkpoint sync available
while forcing the legacy non-VCT path. Fleet nodes use `p2p_stack = "dual"`.
Explicit per-node overrides remain available for staged experiments. The
workflow also writes `/etc/zakura/zakura.toml` and uses each node's existing
`/mnt/data/zakura-cache` snapshot directory, so CI restarts the current
`zakurad.service` against the existing state instead of creating a fresh
database. Volume-backed fleet hosts mount their attached DigitalOcean block
volume at `/mnt/data`; legacy `/mnt/<node-name>-data` paths are compatibility
symlinks only.

The `"dual"` setting enables the experimental Zakura P2P v2 stack alongside the
legacy stack.

The workflow also refreshes a simple fleet status dashboard on
`zakura-testnet-1`:

- service: `zakura-testnet-dashboard.service`
- URL: `http://167.99.103.111:8090/`
- install dir: `/opt/zakura-testnet-dashboard`

The dashboard reads the generated deployer node config and polls each node over
SSH. It shows the running commit from the node log, last restart time, current
RPC height, and whether the height advanced in the last five minutes. Node names
link to `/node/<name>` for per-node host vitals, sync pipeline, and peer detail.

The same service exposes the narrow public website API at
`/ironwood-status.json` and its liveness check at `/healthz`. The public response
selects one healthy node from the highest agreed tip and contains only the
network, Ironwood activation and balance data, observation time, and source
client metadata. It never proxies caller-supplied RPC requests.

It also installs the public broadcast-only JSON-RPC gateway on
`zakura-testnet-1` (see `deploy/gateway/`):

- service: `zakura-broadcast-testnet.service`
- public URL: `https://zakura-broadcast.testnet.valargroup.dev/`
- origin: `http://127.0.0.1:8092/`
- install dir: `/opt/zakura-gateway-testnet`
- TLS front door: `/etc/caddy/Caddyfile` from `deploy/gateway/testnet/Caddyfile`

The gateway allowlists `sendrawtransaction`, rate-limits at 30 req/min/IP, and
load-balances across the testnet `:18232` backends listed in
`deploy/gateway/testnet/backends.toml`.

The workflow also refreshes a static Zakura Ironwood testnet snapshots website on
`zakura-testnet-1`:

- service: `zakura-testnet-snapshots.service`
- URL: `http://167.99.103.111:8091/`
- install dir: `/opt/zakura-testnet-snapshots/site`
- upload dir: `/opt/zakura-testnet-snapshots/site/files`
- metadata: `/opt/zakura-testnet-snapshots/site/snapshots.json`

The deploy refreshes `index.html` but does not delete uploaded snapshot files or
overwrite an existing host-side `snapshots.json`. To publish a snapshot manually,
upload the archive and then edit the metadata on the runner host:

```bash
scp zakura-ironwood-testnet-archive-YYYYMMDD-height.tar.zst \
  root@167.99.103.111:/opt/zakura-testnet-snapshots/site/files/

ssh root@167.99.103.111 \
  '$EDITOR /opt/zakura-testnet-snapshots/site/snapshots.json'
```

Each enabled metadata entry needs `kind` (`archive` or `pruned`), `group`
(`daily`, `monthly`, or `historical`), `file`, `published`, and `sha256`.
Optional display fields include `name`, `size`, `height`, `zebraVersion`, and
`dbFormat`. Entries with `"enabled": false` are kept as hidden examples.

Manual run from a host with SSH access to every node:

```bash
python3 deploy/runner/zakura-cluster-status.py \
  --config deploy/deployer/nodes.toml \
  --host 0.0.0.0 \
  --port 8090 \
  --network testnet
```

## GitHub Actions mainnet fleet deploy

`.github/workflows/zakura-mainnet-deploy.yml` runs the same deployer for the
mainnet fleet on a Linux x86_64 self-hosted runner, expected to be `us-east-0`
with the `zakura-mainnet-deployer` label. It builds the native `zakurad` binary
and deploys it to:

- `asia-0` — `root@165.22.54.66`
- `us-0` — `root@104.131.184.123`
- `us-east-0` — `root@159.65.183.89`
- `us-west-0` — `root@143.244.184.176`
- `canada-0` — `root@159.203.38.10`
- `europe-west-0` — `root@64.227.44.93`
- `europe-central-0` — `root@161.35.156.226`
- `asia-south-0` — `root@139.59.64.115`
- `asia-pacific-0` — `root@168.144.173.250`
- `zakura-compat` — `root@159.203.113.196`
- `archive-vct-off` — `root@104.131.174.28`
- `asia-hedged` — `root@68.183.178.89`
- `asia-scored` — `root@206.189.45.15`

The first nine run a hand-provisioned `zakurad` systemd service.
`zakura-compat` runs `zakurad-compat` alongside a native `zcashd` sidecar on the
same host. `archive-vct-off` is a legacy archive node — `vct_fast_sync = false`,
so it never fast-synced and holds per-height commitment trees at every height.
That is what makes it the supported generator for the release-state historical
frontier grid, whose entries then come from reads rather than from replaying a
fast-synced node's absent band. It is not a public bootstrap peer and is
deliberately absent from the node ids in `zakura-network`, and it runs
`p2p_stack = "legacy"` rather than the fleet's `dual`: on `dual` its verified body
tip wedged roughly 6,000 blocks behind its own header chain while the v2
coordinator logged `accepted block apply lost terminal observation; apply
lifecycle is failed`. The fleet is binary-only, so that setting lives in the
node's own config; flipping this host to config-managed without carrying it
across would silently reintroduce the stall.

Mainnet Linux nodes use the selected deployment ref except for `asia-scored`,
which stays pinned to the build that supports its experiment config. The default
deployment template enables scoring and hedging when it renders a Mainnet node
config. Set `manage_config = true` on a new fleet entry if the deployer will
install its config and service. For a hand-provisioned node, include the same
setting in its initial config, as on the Mac verifier:

```toml
[network.block_download_score_and_hedge]
enabled = true
```

One fleet entry buys three things, because the dashboard and the alerting both
derive from the same config. `zakura-mainnet-deploy.yml` copies the generated
`nodes.ci.toml` into `/opt/zakura-mainnet-dashboard/nodes.toml`, so a node added
here appears on the status dashboard; `zakura-cluster-watchdog.py` then reads
that dashboard's `/data` and alerts `#zakura-alerts` when a node stays unhealthy.
Nothing separate has to be registered for monitoring. Note that the dashboard
step runs `if: always()` and rewrites the whole node list, so it picks up a new
node even on a deploy scoped to one host with `--node`.

A node only becomes deployable once the deployer runner can reach it. The fleet's
deploy key is `zakura-mainnet-deployer@us-east-0`; it must be in the node's
`~/.ssh/authorized_keys`, and the node's address must be in the workflow's
host-key pin list. A host that is missing the key fails the deploy with
`Permission denied (publickey)` at the scp step, after a successful build.
One-time runner bootstrap from an operator machine with SSH access and CI
credentials in `~/agents-env`:

```bash
cd deploy/deployer
./mainnet/bootstrap-zakura-mainnet-runner.sh
```

The workflow is manual (`workflow_dispatch`) with the same inputs as testnet
(`ref` defaults to `main`, plus `force_rebuild`, `no_restart`, `node`).
Use `operation=dashboard` to refresh the status site and profiler tunnels from
the selected workflow branch. The dashboard operation ignores binary deployment
inputs.

**Binary-only deploy (`manage_config = false`).** The mainnet nodes were
provisioned by hand with rich, per-node configs — `external_addr`, custom peers,
mempool/sync tuning, and an inline `zakura_node_secret_key` that pins each node's
Zakura identity (the node ids hardcoded as bootstrap peers in
`crates/zakura-network/src/zakura/handler.rs`) — and their state DB lives at
`/root/.cache/zebra`. Rendering the deployer's managed config over that would
change every node id and drop the tuning. So the generated CI config sets
`manage_config = false`: the deployer swaps `/usr/local/bin/zakurad` and restarts
the existing `zakurad` service, leaving the config, unit, and cache untouched. The
`rpc_listen_addr` / `log_file` / `p2p_stack` /
`[defaults.zakura] bootstrap_peers` in that config are read-only inputs for the
dashboard's SSH probe, not deployed to nodes. On-node configs should use
`network.p2p_stack` (not the deprecated `v2_p2p` /
`legacy_p2p` bools). Reproducing these configs in the deployer's managed model
is separate future work.

The workflow refreshes a fleet status dashboard on `us-east-0`:

- service: `zakura-mainnet-dashboard.service`
- URL: `https://status.mainnet.zakura.valargroup.dev/` (Caddy; the server
  listens on `127.0.0.1:8090` only)
- install dir: `/opt/zakura-mainnet-dashboard`

The fleet pages (`/`, `/node/*`, `/profile/*`) and their data (`/data*`) need a
shared password: visitors sign in at a login page and get a one-week cookie
(`/logout` clears it). The public APIs (`/ironwood-status.json`, `/v1/*`) and
`/healthz` stay open, and processes on the host reading `127.0.0.1:8090`
directly (the fleet watchdog) need no login. The password is the repository
secret `ZAKURA_STATUS_DASHBOARD_PASSWORD`; each deploy writes only its hash to
`/etc/zakura-mainnet-dashboard/dashboard.env` (root, mode 600). Login cookies
are signed with a key the server makes at startup and never stores, so every
dashboard restart (each deploy) signs everyone out. To change the password,
update the secret and redeploy. Without the secret the deploy fails rather than
serving the pages openly. Logins are accepted only through the HTTPS hostnames;
the server listens on loopback.

It also installs the public broadcast-only JSON-RPC gateway on the same host
(see `deploy/gateway/`):

- service: `zakura-broadcast-mainnet.service`
- public URL: `https://zakura-broadcast.valargroup.dev/`
- origin: `http://127.0.0.1:8092/`
- install dir: `/opt/zakura-gateway-mainnet`
- TLS front door: `/etc/caddy/Caddyfile` from `deploy/gateway/mainnet/Caddyfile`

The gateway allowlists `sendrawtransaction`, rate-limits at 30 req/min/IP, and
load-balances across the mainnet `:8232` backends listed in
`deploy/gateway/mainnet/backends.toml`.

It is the same `zakura-cluster-status.py` as testnet. Manual run:

```bash
python3 deploy/runner/zakura-cluster-status.py \
  --config deploy/deployer/nodes.toml \
  --host 0.0.0.0 \
  --port 8090 \
  --network mainnet
```

The mainnet workflow also installs a Slack watchdog on `us-east-0`:

- service: `zakura-fleet-watchdog.service`
- install dir: `/opt/zakura-fleet-watchdog`
- state file: `/var/lib/zakura-fleet-watchdog/state.json`
- env file: `/etc/zakura-fleet-watchdog/env`
- suppression file: `/run/zakura-fleet-watchdog/deploy-suppressed-until`

The watchdog polls the mainnet dashboard locally at
`http://127.0.0.1:8090/data` and the testnet dashboard at
`http://167.99.103.111:8090/data`. It posts transition alerts to Slack
`#zakura-alerts` via an incoming webhook in `SLACK_WEB_HOOK`. Mac/Linux
divergence and mainnet fleet-wide stalls also page through PagerDuty with
`PAGERDUTY_ROUTING_KEY`; see `deploy/runner/README.md`. A node alert fires
when either of these conditions stays true for at least 10 minutes:

- `health` is `down` or `rpc_error`
- `seconds_since_advanced` is at least 600 seconds

The watchdog waits 30 minutes and posts one fleet alert when every observable
node shares the same height and block hash. The fleet must have at least two
observable nodes. A missing or different block hash keeps the 10-minute node
alerts. Down alerts take precedence over stalled alerts, so a node only produces
one active alert at a time. The watchdog also alerts if a dashboard endpoint is
unreachable, malformed, or serves a stale collector snapshot for at least 10
minutes. It posts one recovery message when a node or dashboard recovers.
Persistent failures do not post on every poll cycle.

Mainnet restart deploys write a 20-minute fleet mute on `us-east-0` after build
and profiler preparation. A systemd drop-in preserves the marker through the
workflow's watchdog restart. Deploys that restart `zakura-compat` also write
`/run/zakura-watchdog/deployment-suppressed-until` on that node to mute the
dedicated compatibility check. Both checks continue collecting observations.

After deploying `zakura-compat`, the workflow waits up to 10 minutes for peering,
RPC and height checks to pass, then waits up to one minute for a fresh, healthy
sidecar observation on the fleet dashboard. The workflow fails if readiness
times out.
Cleanup clears both markers after the watchdog refresh and readiness check,
including on failure or cancellation when the runner remains available. Any
marker left behind expires 20 minutes after it was written. See
`deploy/runner/README.md` for the compatibility checks and alert behavior.

Manual dry run from `us-east-0`:

```bash
python3 /opt/zakura-fleet-watchdog/zakura-cluster-watchdog.py \
  --config /opt/zakura-fleet-watchdog/fleets.toml \
  --state-file /tmp/zakura-fleet-watchdog-state.json \
  --once \
  --dry-run
```

Local status checks:

```bash
systemctl status zakura-fleet-watchdog
journalctl -u zakura-fleet-watchdog -f
```

## Continuous genesis sync fleet

The permanent seven-node genesis sync canary is managed separately under
`deploy/continuous-sync/`. It repeatedly builds latest `origin/main`, wipes only
its dedicated disposable state, syncs from genesis to tip, posts Slack
completion/failure alerts through its codified monitor timer, and retains five
days of logs and traces.

See `deploy/continuous-sync/README.md` for the inventory, workflow, safety
invariants, replacement-node bootstrap, and manual `status` / `resume` commands.

## Ephemeral PR test nodes

`.github/workflows/zakura-pr-node.yml` reuses this deployer on a throwaway
DigitalOcean droplet to test a single PR against a real node for ~1 hour: the
droplet image bakes a repo clone, a warm `CARGO_TARGET_DIR`, and a
`root@localhost` SSH identity, so the workflow just writes a one-node config and
runs `deploy.py build` / `deploy` / `status` on the droplet itself. See
`docs/pr-node-do-setup.md`.

## How the build cache works

`commit` is resolved to a full SHA (`git rev-parse`). The binary is cached at
`.build-cache/zakurad-<sha>` by default, or under
`$ZAKURA_DEPLOYER_BUILD_CACHE_DIR/zakurad-<sha>` when that environment variable
is set. A cached binary is reused only if `zakurad --version` runs successfully;
the SHA-named cache file ties the binary to its commit. Two nodes on the same
commit build once. Each build happens in a throwaway detached `git worktree`, so
your dirty working tree is never touched. Use `--force` to rebuild the exact-SHA
binary unconditionally while still allowing Cargo to reuse `$CARGO_TARGET_DIR`.

The GitHub Actions deploy workflows set persistent cache locations outside the
checked-out workspace:

- Testnet: `CARGO_TARGET_DIR=/mnt/data/zakura-deployer/cargo-target` and
  `ZAKURA_DEPLOYER_BUILD_CACHE_DIR=/mnt/data/zakura-deployer/binaries`.
- Mainnet: `CARGO_TARGET_DIR=/root/.cache/zakura-deployer-target` and
  `ZAKURA_DEPLOYER_BUILD_CACHE_DIR=/root/.cache/zakura-deployer-binaries`.

Old exact-SHA binaries are pruned after successful builds. The current binary is
always kept, and `ZAKURA_DEPLOYER_BUILD_CACHE_RETAIN` controls total retained
binaries (default `12`). Remove the cache directory manually only when no deploy
job is running.

When a cache path is under `/mnt/data`, the deployer verifies that `/mnt/data` is
a real mount point before building. Managed `zakurad` units rendered by the
deployer also require `/mnt/data` before starting, preventing a missing volume
from creating chain state on the root disk.

For new DigitalOcean volume-backed fleet hosts, format and mount the attached
volume at `/mnt/data` in `/etc/fstab`; do not use droplet-specific mount names
for new hosts.

## What gets installed on a node

- Binary at `bin_path` (default `/usr/local/bin/zakurad`), previous kept as `.bak`.
- Rendered config at `config_path` (default `/etc/zakura/zakura.toml`) with
  `[tracing] log_file` pointed at `log_file`.
- Unit at `/etc/systemd/system/<service_name>.service` running
  `zakurad -c <config_path> start` with `Restart=always`.
- Network sysctls from `deploy/sysctl/60-zakura-network.conf` at
  `/etc/sysctl.d/60-zakura-network.conf`, loaded on every deploy. They raise
  the UDP socket buffer caps so the 7 MiB buffers that zakurad's QUIC socket
  requests are not clamped. They also raise the control-message buffer, the
  ingress backlog and the UDP memory limits for block bursts, and keep
  `fq_codel` as the default qdisc. zakurad picks them up at its next restart. The
  release-state publisher skips this step.

The deterministic `log_file` is the single source of truth shared by the running
node (writer) and `logs fetch`/`logs follow` (reader).

### Release-state publisher

The mainnet archive publisher uses `release_state_publisher = true` on its node
entry. This requires a binary-only systemd Mainnet archive node and an existing
archive publisher installation on `roman-zakura-archive-vct-off`. It builds the
node and offline exporter at the same commit and verifies publication after the
restart. `--no-restart` is rejected for selections containing this node. See
[the publisher runbook](../release-state/README.md#updating-the-archive-publisher)
for locking, validation, and failure recovery.

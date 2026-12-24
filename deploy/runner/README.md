# Zakura Runner Services

This directory contains helper services and scripts that run on Zakura deploy or
benchmark hosts. The deploy workflows copy the tracked service files here onto
the self-hosted runners.

The public `sendrawtransaction` broadcast gateway lives under
[`deploy/gateway/`](../gateway/README.md).

## Cluster Status and Public Ironwood API

`zakura-cluster-status.py` polls authenticated node RPC endpoints over SSH and
serves both the existing fleet dashboard and a narrow public API:

- `GET /ironwood-status.json` returns a fresh, verified website response.
- `OPTIONS /ironwood-status.json` handles the allow-listed CORS preflight.
- `GET /bonsai-status.json` returns NU8 progress (tip, activation height, blocks
  remaining, tip time) and the transparent pool split into legacy and post-quantum
  (PQ) coins, with the same agreement, freshness and rate limits as the Ironwood
  response. `OPTIONS` handles its preflight.
- `GET /healthz` reports service liveness.
- `GET /data` retains the existing fleet dashboard and watchdog response.
- `GET /node/<name>` serves the per-node detail page.
- `GET /data/node/<name>` returns that node's detail payload.
- For a node that runs the [continuous profiler](../profiler/README.md) (its entry
  sets `monitor = { profiler_url = "http://host:port" }`), the fleet table marks
  it "profiled" and its node page adds a "CPU profile" section, whose requests
  `GET /profile/<name>/api/...` forwards to the profiler. `GET /profile/<name>`
  redirects to `/node/<name>#profile`.

The public Ironwood response is unavailable with HTTP `503` if the service
cannot verify a matching network, Ironwood pool, tip, or source client, or if
the most recent complete observation is more than 120 seconds old. The endpoint
is rate-limited and permits cross-origin reads from `https://zakura.com`, and on
mainnet also from the Bonsai explainer sites (`https://bonsai.zakura.com`,
`https://pq-transparent.valargroup.dev`) and their local preview on port 4160.

The node reports one transparent pool that already includes PQ coins, and keeps
no PQ total of its own. With `--bonsai-rpc <node RPC URL>` the service counts
them itself: from NU8 activation it reads each block with `getblock <hash> 2`,
keeps the unspent PQ outputs (`pqvout`) and drops the ones PQ inputs (`pqvin`)
spend. Only a PQ input can spend a PQ output and it can spend nothing else, so
that total is exact. The count is saved to `--bonsai-state` after each pass and
resumes from there after a restart; a reorg up to 100 blocks deep rolls back in
place and a deeper one recounts from activation. `pq_scanned_height` names the
last block counted. After activation and without `--bonsai-rpc`, the response is
`503` with `pq_pool_unavailable`.
Testnet additionally permits the two development origins on port `1111`.

### Per-Node Detail

Node names in the fleet table link to `/node/<name>`. Both routes serve the same
HTML; the page branches on `location.pathname`, so the CSS and formatters are
shared and there is no second template to keep in sync.

The detail page leads with host vitals — free disk on the state directory,
available memory, process RSS, load, uptime, systemd restart count and kernel OOM
kills — then chain position, the sync pipeline, and peers. None of the vitals
need a metrics endpoint, so they populate on every node including `zcashd-compat`.

The sync and peer panels read the node's Prometheus exporter. The probe scrapes
`http://<metrics_endpoint>/metrics` from inside the node and filters it against a
small allowlist before returning, so a few KB crosses the ssh pipe rather than the
full ~350-name surface. Set `metrics_endpoint` and `health_listen_addr` in the
deployer config to populate these; where they are unset the panels say so instead
of rendering blanks.

Sparklines come from an in-memory per-node ring buffer sized by
`--history-window` (default 3h). This history is deliberately not persisted:
`--state-file` carries the durable orphan-pair and stall timers, and losing
sparklines across a dashboard restart is acceptable.

The probe collects a redacted tail of the node's `ERROR`/`WARN` log lines, but
the page does not serve it unless the dashboard runs with `--expose-logs`. These
dashboards are public and unauthenticated, so log text stays off by default even
though peer addresses are already redacted on the node.

### Block Propagation

On a fleet whose nodes run the continuous profiler (`deploy/profiler/`), the
dashboard also serves `/propagation`: for each recent block, when each node
first heard of it and from which of our nodes or from outside, how long it
then waited to ask, downloaded, verified, committed and told its peers, and
every announcement between two of our nodes. Below that are medians per node
and per pair of nodes over the blocks shown. The fleet page links to it, and
every node name on it links to that node's own page (`/node/<name>`).
Selecting a block in the list of recent blocks shows its path and puts it in
the page address (`/propagation#block=<hash>`), which then leads to that block
for as long as the nodes still report it.

`/propagation/data` is the same as JSON. The dashboard asks each node's
profiler for its recent blocks (`/api/propagation`) at most once every 10
seconds, and `propagation.py` joins them by block hash on one time axis that
starts when the first node heard of the block. A node that did not answer is
listed as unreachable and the rest are still joined. Coverage counts include only
configured profiled nodes. A block can be absent even when its profiler answers;
only blocks recorded by every profiled node contribute to the complete-coverage
timing summary.

Times come from each node's own clock. The page shows each node's clock error
as its time service reports it and marks a time between two nodes that is smaller than
their combined error. A node whose trace clock disagrees with its log by more
than 50 ms, as builds before the trace clock fix do, is placed by its log
instead and marked.

The page also says who served each block. In the selected block's table every
node has a "Downloaded from" column, and its "First heard from" column names
the outside peer that announced the block first when the node has written that
connection's address (in a request it sent the same connection, matched by the
connection's number). "Slowest downloads" lists the 50 slowest
single attempts over the blocks shown, with the node that made it, the peer,
its software, the block and its size; selecting one shows its block. "Peers
outside the fleet" has one row per outside IP address, slowest first: its
software (`/Zakura:1.8.7/` reads "Zakura 1.8.7", and zcashd's `/MagicBean:6.2.0/`
reads "zcashd 6.2.0"), which of our nodes
downloaded from it, how many attempts were recorded and how many legacy attempts
failed, and the median, 9-in-10 and slowest time of the ones that delivered a block.
"By software" groups the same downloads by the exact software name each peer
sent, most peers first, with each version's peer count and the times of all its
downloads.

A peer is one of four kinds. One of our nodes, recognised by its Zakura label
or by the address the node list reaches it at, is shown by name. A peer whose
address the node did not record reads "address hidden": that is every peer
until a node runs a build that writes download rows and has restarted with
`expose_peer_addresses` on (`deploy/profiler/README.md`). A peer whose address
is on the dashboard's private list (below) reads "private peer". Any other is
an outside peer, shown by IP address.

A peer's software is the name it sent in the legacy handshake. A peer that
sent an empty name reads "no name sent". A Zakura peer the node dialled
directly, without a legacy handshake first, sends no name at all and gets no
upgrade row, so its downloads read "address hidden" and "Zakura, version not
recorded".

An outside peer's location (city and country) comes from DB-IP's free "IP to
City Lite" database, read on the dashboard host with the `python3-maxminddb`
package (`peer_location.py`, `--geo-db`); no address is sent anywhere to be
located. The mainnet deploy keeps the database in
`/var/lib/zakura-mainnet-dashboard/geo/` and downloads a new one when the
installed copy is not this month's. Locations are approximate and the page
credits DB-IP, as its licence asks. Only peers that may be shown are located,
so a private peer has no location. Without the database or the reader, the
column reads "unknown" and the page is otherwise unchanged.

Limits: a legacy download time is in whole milliseconds and includes any wait
behind other requests on the same connection. A peer that connects to us does
so from a temporary port, so peers are told apart by IP address alone and two
nodes behind one address are one row.

The failure column is explicitly **Legacy failures**. Zakura downloads are recorded
when a body arrives, so zero does not establish that a Zakura peer had no failed
requests. Its existing range-unavailable event describes an entire request, which
can include bodies already delivered; expanding it into per-block failures would
overcount. Timeouts and range endings need request-level correlation before they
can contribute comparable failure counts.

**Private addresses.** The addresses in
`/etc/zakura-mainnet-dashboard/private/addresses.json` are never shown. The
list exists only on the dashboard host, so that is where they are dropped:
when the nodes' records are joined, a download from such an address keeps its
time and loses its address, its software and its Zakura label, however the
node wrote the address (with a port, or as IPv4 inside IPv6). If the list is
required and cannot be read, `/propagation/data` answers 503 and serves
nothing. Like every JSON response, the result then passes the dashboard's
address filter. The privacy check that runs after a Mac dashboard deploy
(`audit_public_privacy` in `deploy/deployer/zakura-mac-cranelift-manager.py`)
fetches `/propagation` and `/propagation/data` and fails if the address
appears. Like the other fleet pages, both need the dashboard password when one
is set. Anything new that shows peer addresses must do the same three things:
drop the private ones where the list is, refuse to serve without it, and be
added to that check.

Legacy announcements between our nodes are only visible when the nodes run a
build that writes `legacy_gossip.jsonl` and know each other's names
(`fleet.py peer-names`). Without those, a legacy node still appears with its
own stage times, and its source shows as outside the fleet.

`propagation.py`, `propagation.html`, `peer_location.py`, and the shared
`peer_addresses.py` are installed beside `zakura-cluster-status.py`; the
dashboard loads them only when a node in its list has a `profiler_url`.

### Tip Agreement and Orphan Pairs

Each poll groups the fleet by `(height, tip hash)`. A single group means the
nodes agree; several groups at the leading height mean a split, and the
dashboard labels each node `majority`, `fork`, `ahead`, or `behind`. Fork depth
between two tips at the same height is estimated from best-chain ancestor
hashes sampled at 1, 2, 5, 10, and 32 blocks back, so an unresolved fork reports
`> 32 or unknown` rather than a wrong number.

A node whose height drops or whose tip hash changes at the same height records
an orphan pair: the discarded hash, the new canonical hash, and the depth. Pass
`--state-file` to persist that history across restarts; the deploy workflows
point it at `/var/lib/zakura-<network>-dashboard/orphan-pairs.json`. Without the
flag the history is in-memory only and is lost on every restart.

## Fleet Slack Watchdog

`zakura-cluster-watchdog.py` is a small stdlib-only Python service that polls the
mainnet and testnet cluster status dashboards and posts Slack transition alerts
when a fleet node remains unhealthy.

It is installed by `.github/workflows/zakura-mainnet-deploy.yml` on `us-east-0`:

- systemd service: `zakura-fleet-watchdog.service`
- install dir: `/opt/zakura-fleet-watchdog`
- config: `/opt/zakura-fleet-watchdog/fleets.toml`
- state: `/var/lib/zakura-fleet-watchdog/state.json`
- Slack env: `/etc/zakura-fleet-watchdog/env`
- deploy suppression marker: `/run/zakura-fleet-watchdog/deploy-suppressed-until`

The default config in `fleet-watchdog.toml` watches:

- mainnet: `http://127.0.0.1:8090/data`
- testnet: `http://167.99.103.111:8090/data`

Alerts fire only after a sustained condition:

- `health` is `down` or `rpc_error` for at least 10 minutes
- one node's height has not advanced for at least 10 minutes
- a strict majority of observable nodes shares the highest observed height and
  block hash for at least 30 minutes, with at least two participating nodes
- a dashboard endpoint is unreachable, malformed, or serves a stale collector
  snapshot for at least 10 minutes

Stall alerts include a fixed set of sync-pipeline and VCT repair metrics. The
fleet `/data` response copies only those numeric fields into each row. The
watchdog therefore uses the same collector snapshot for the stall condition and
its diagnostics. The diagnostic object contains no per-node history, logs, or
addresses.

The watchdog coalesces that majority tip into one fleet alert. Nodes at lower
heights keep their individual stall timers, so a lagging or resyncing node does
not cause a separate alert for each node at the majority tip. A higher observed
tip, conflicting hashes at the highest height, a missing height/hash/timer on
any observable node, or the absence of a strict majority keeps individual
incident tracking. Down and starting nodes do not participate in the tip
comparison. Down alerts take precedence over stalled alerts and retain their
own timers.

When a shared tip starts advancing, former tip followers get up to two minutes
for propagation before their individual stall alerts can fire. Starting this
grace requires a shared observation within the preceding two minutes, no
existing individual alert for the node, complete tip observations, and reported
ancestry linking all higher tips to the former shared block. A shared fleet
warning does not disqualify its followers.

The watchdog persists each reference's last positively linked tip. Later
snapshots can link through that tip when the collector does not sample the
exact distance to the original shared block. If neither distance is sampled,
an already proven reference retains only the remainder of the original grace;
its unproven newer tip is not saved as an ancestry witness. Missing node
height/hash/timer, conflicting hashes or ancestry, a reference rolling back,
or an unproven new reference cancels the grace. This adds no collector RPCs.

The grace timer starts when the newer block is first observed and survives
restarts; more blocks do not extend it. A node that remains stuck then follows
the existing stall threshold. A new watchdog with no prior shared observation,
or an initial extension whose ancestry cannot be established, uses the batched
fallback.

This comparison is within the monitored fleet, not an independent verification
of network health. A correlated sync failure can also produce agreement, so the
30-minute shared warning remains enabled. The existing 10-minute individual
stall, RPC/down, and dashboard thresholds remain in place. Only the narrow
propagation grace can defer an otherwise due node stall. Testnet uses the same
policy.

The watchdog posts only on transitions. Persistent failures do not post every
poll. A transition to another unhealthy state is labeled as a condition change,
not a green recovery. Consolidating alerts or changing shared-tip ownership is
informational; clearing a shared stall after height progress is a recovery.

### Batched delivery

Each fleet sends at most one Slack payload per poll. Simultaneous transitions
share a message containing the essential lines for each incident and dashboard
links. Single incidents retain their detailed diagnostics. Eleven simultaneous
stall alerts and eleven simultaneous recoveries therefore produce two messages,
even when tip grouping is unavailable. The messages are grouped at the sender;
they are not Slack thread replies.

Larger batches split at the message size limit without dropping incident
summaries. Remaining chunks stay in `pending_delivery` in the state file and
send one per poll, in order. Each payload includes its observation time (except
a legacy single message that already fills the size limit), so delayed delivery
is distinguishable from a fresh observation. Polling and incident tracking
continue while delivery is pending, including recoveries and new failures.
Deployment suppression defers queued payloads until the suppression expires.

The watchdog checkpoints queued messages before sending and checkpoints each
successful acknowledgement. Confirmed alert state changes are committed when
the fleet's pending messages have all been accepted. Failed payloads retry after
restart; acknowledged chunks are not retried after their checkpoint. Delivery
is at least once: a timeout after Slack accepts a message, or a crash before the
acknowledgement checkpoint, can still repeat that payload. Keep the state file
when upgrading and allow pending delivery to drain before reverting to a
watchdog version that does not understand the queue. A prolonged Slack outage
can grow the queue; the watchdog retains those transitions instead of dropping
them.

### Decision evidence

The `decisions` state bucket retains the last 16 grouping/tip/grace changes per
fleet, with at most 64 rows per entry. It records observation time, the grouping
reason, participant names, heights, hashes, and progress ages. It excludes RPC
credentials, webhook URLs, and arbitrary diagnostics. Row counts identify a
truncated fleet snapshot. Pending delivery retains its prospective decision
history until acknowledged.

Slack delivery is **webhook-only**. Set:

- `SLACK_WEB_HOOK`

Do not commit real Slack credentials. Install them on the runner in
`/etc/zakura-fleet-watchdog/env` with mode `600`, or provide the
`SLACK_WEB_HOOK` GitHub Actions environment secret so the deploy workflow
writes the env file.

### Escalation

A few critical mainnet incidents also page through PagerDuty, which
re-notifies until the page resolves:

- Mac/Linux comparison `tree_mismatch` or `chain_disagreement`
- `mac-os-cranelift` fork
- mainnet fleet-wide (shared) stall

Pages follow the same incident thresholds and recovery rules as Slack, even
when Slack delivery fails. Mac comparison paging keeps its own persistent
latch; fleet paging reads the pending Slack batch. Deploy suppression and
comparison mutes pause paging transitions. A divergence that later reports `unavailable` or
`coverage_gap` keeps its page open until the comparison matches again. Failed
PagerDuty requests are retried each poll; the dedup key makes retries safe.
Set `PAGERDUTY_ROUTING_KEY` (an Events API v2 integration key) in the same env
file, or provide the `PAGERDUTY_ROUTING_KEY` GitHub Actions environment secret.
Without it, the watchdog logs once and does not page.

Manual checks on `us-east-0`:

```bash
systemctl status zakura-fleet-watchdog
journalctl -u zakura-fleet-watchdog -f
```

One-shot dry run:

```bash
python3 /opt/zakura-fleet-watchdog/zakura-cluster-watchdog.py \
  --config /opt/zakura-fleet-watchdog/fleets.toml \
  --state-file /tmp/zakura-fleet-watchdog-state.json \
  --once \
  --dry-run
```

During mainnet restart deploys, the workflow writes a Unix timestamp 20 minutes
in the future to `/run/zakura-fleet-watchdog/deploy-suppressed-until`. The
workflow preserves this file through the watchdog restart and removes its own
marker during cleanup. While the marker is active, new failure alerts are logged
locally but not posted to Slack. The timestamp limits the mute if cleanup fails.

## Release-State Availability

Release-state pointer and metadata requests wait one hour from the first failed
fetch before alerting. Any failure counts, including timeouts, HTTP errors such as
429 or 5xx, dropped connections, and unparsable responses. Consecutive failures
share the same timer, which survives watchdog restarts. A successful, valid check
resets the timer. Recovery is posted only if a failure alert was sent. An active
alert stays latched through failed fetches, so the next valid check can send its
recovery without losing or duplicating the original alert. Once both files load,
unreadable metadata and incomplete or stale bundles still alert immediately. The
freshness limit remains 48 hours.

## Mainnet Difficulty Headroom

The Mainnet fleet watchdog sends difficulty warnings and recoveries to the
existing `#zakura-alerts` webhook when `difficulty_monitor = true` on the
Mainnet fleet. It reads only our fleet's accepted tips; no explorer, external
RPC, new secret or additional node RPC request is required. The collector
includes the exact `difficulty_bits` from its existing accepted-tip header
request, bound to that tip's hash and height.

Headroom is the maximum admitted target from PR #1915 divided by the observed
target. This equals observed difficulty divided by the fixed admission floor.
Decisions use integer arithmetic; rounded ratios are for Slack display only.
The reference target, multiplier and starting height have a CI coupling check
against the node's Rust policy, so a policy update must update monitoring too.

| Condition | Notification |
| --- | --- |
| Headroom below 2× for 15 minutes | Warning |
| Headroom below 1.25× | Immediate critical escalation |
| Headroom below 1× | Immediate floor-breach escalation |
| Headroom above 2.25× for 15 minutes | Recovery |
| Observation unavailable for 10 minutes | Separate monitoring-unavailable alert |

The monitor selects the highest fresh Mainnet accepted tip and requires a
second fleet node to corroborate its hash, or its sampled ancestry when the
second node is behind. Conflicting tips or targets cannot establish health;
tip-only reporters can corroborate a hash when another node supplies the
target for that same highest hash, including the macOS verifier's tip report.
Missing data at the highest tip cannot fall back to a lower, easier-to-monitor
tip. Observations require fresh collection and node timestamps. A tip that
does not advance in 10 minutes becomes unavailable even if a restarted
collector refreshes its timestamps. Gaps over three minutes interrupt the
warning and recovery holds. Unavailability preserves an existing difficulty
incident, and restoring observations is distinct from difficulty recovery.
Severity remains latched until the recovery condition, with one notification
per escalation and no repeated posts for unchanged conditions.

All fleet nodes may share the admission floor. If they all stop accepting
blocks below it, this monitor cannot establish those unseen blocks' difficulty.
It reports stale observations and retains the existing fleet stall alerts;
an old accepted target never proves fresh health. A floor-breach alert is
possible only when a fleet node actually accepts and reports such a block.
Peer-supplied rejected headers are not an alert source. Operators should
inspect fleet progress and prepare a reviewed policy update; the monitor
never changes the floor or adds PagerDuty escalation.

Incident timers and transitions share the existing durable fleet Slack queue.
Slack failures and deployment suppression defer delivery without discarding
alerts or recoveries. Existing webhook acknowledgement crash limitations apply.

Roll out the collector update on the Mainnet dashboard before activating the
watchdog configuration, and verify `difficulty_bits` on at least two advancing
Mainnet nodes. The monitoring-only `fleet-deploy` operation updates the
watchdog, not the dashboard; updating only that package leaves the source
unavailable. Use the existing dashboard installation procedure and then deploy
the monitoring package from an exact tested commit. Preserve incident state.
Check the installed policy and fresh observations before testing labeled
failure and recovery notifications in `#zakura-alerts` with temporary state.
Activation and real-channel acceptance are separate from merging the code.

## NU7 Dashboard Availability

The fleet watchdog can check a public NU7 dashboard endpoint through its HTTPS
route. No target is configured now: the NU7 fork host behind
`https://api.nu7.valargroup.dev/v1/dashboard` was torn down. To watch a new
fork, add a `[[nu7_dashboard]]` entry with `name`, `url` and `dashboard_url` to
`fleet-watchdog.toml`. The target shares the service's 60-second polling,
request timeout, 10-minute dashboard threshold, deployment suppression,
persisted state and durable Slack delivery to `#zakura-alerts`.

A response must use dashboard and observation schema version 1, contain finite,
positive `generatedAt` and `status.observedAt` timestamps, and report `live`,
`degraded` or `unavailable`. Both timestamps must be less than 10 minutes old
and no more than 60 seconds ahead of the monitor's clock. Already stale data
alerts on the first poll, using the oldest timestamp to measure its age.
Connection errors, HTTP errors, malformed responses and explicit `unavailable`
observations alert after 10 minutes of continuous failure. Changing failure
reasons does not restart that timer or create another incident.

Fresh `degraded` data counts as available: this lane monitors publication,
not validator agreement or block progress. It sends one failure and one
recovery notification per incident. Pending messages survive restarts and
Slack delivery failures through the existing queue; webhook delivery retains
its existing possibility of a duplicate after a crash during acknowledgement.
Fleet deployment suppression delays delivery while polling continues.

The existing monitoring package includes the lane and its synthetic tests.
Activate it separately through the monitoring-only `fleet-deploy` path after
review; no node restart or new service is required. Before declaring it live,
verify the installed version and confirm labeled failure and recovery messages
in `#zakura-alerts` through the configured webhook. This change adds no
PagerDuty escalation or automatic remediation.

## Compatibility Monitoring

The fleet watchdog also monitors the zcashd-compat pair on `zakura-compat`
(`root@159.203.113.196`). It replaces the Rust `zakura-watchdog` sidecar and its
Sentry reporting; failures and recoveries go to `#zakura-alerts` with the other
fleet alerts.

The stdlib-only package `zakura_monitoring/` is shared by both hosts:

| Module | Role |
| --- | --- |
| `compat.py` | Local checker: process, peer-pinning and height-drift predicates |
| `monitor.py` | Fleet lane: bounded probe worker and untrusted-outcome validation |
| `remote.py` | Bounded subprocess and SSH execution |
| `slack.py` | Slack sanitization and webhook transport |
| `state.py`, `delivery.py` | Durable state and batched, retried delivery |
| `suppression.py` | Fleet and compatibility deployment markers |
| `install.py` | Versioned releases, cutover and rollback operations |

### Checker

`zakura-compat-check` (and its thin wrapper `deploy/zcashd-compat/sync-check.sh`)
checks, in order: a `zakurad .*--zcashd-compat` process, a `zcashd .*-connect`
process, zcashd `getconnectioncount == 1`, and absolute zakurad/zcashd
`getblockcount` drift `<= HEIGHT_MAX_DRIFT` (default 10, as in the deployed Rust
watchdog; `HEIGHT_MAX_DRIFT=30` gives the same ~12 minutes at NU7's 25-second
spacing). It reads the variables of the former shell check:
`ZAKURA_RPC_URL`, `ZAKURA_COOKIE_FILE`, `ZAKURA_RPC_CONF`, `ZAKURA_RPC_USER`,
`ZAKURA_RPC_PASSWORD`, the `ZCASHD_*` equivalents, the process patterns,
`HEIGHT_MAX_DRIFT`, `SYNC_CHECK_TIMEOUT` (600), `SYNC_CHECK_INTERVAL` (15) and
`WATCHDOG_RPC_TIMEOUT` (30). A cookie file wins over a config file and
user/password; an explicitly empty cookie path disables cookie auth.
Command-line flags override the environment, which overrides `--env-file`.

- `zakura-compat-check probe` runs one cycle and always prints one JSON outcome
  (schema `zakura-compat-outcome/1`): status, predicate, numeric details,
  observation time and suppression metadata. Health failures exit 0; invalid
  configuration exits 2.
- `zakura-compat-check check` retries every 15 seconds within a 600-second
  deadline that also bounds each RPC. It exits 0 on pass, 1 on failure or
  deadline, 2 on invalid configuration, and never reads Slack or suppression.

Outcomes and errors contain fixed predicates, error categories and integers
only: never cookies, passwords, URLs, response bodies or logs.

### Fleet Lane

With `ZAKURA_COMPAT_MONITORING=1` (written by cutover as the drop-in
`zakura-fleet-watchdog.service.d/80-compat-monitoring.conf`) the watchdog probes
the single `[[compatibility]]` target in `fleet-watchdog.toml` every 60 seconds:
one worker thread, at most one probe in flight, and a 120-second hard timeout
covering SSH, RPC, output collection and process cleanup. Pipe reads are
non-blocking, so a detached descendant holding stdout open cannot strand the
worker. It uses root's SSH identity with `BatchMode=yes` and the
host key pinned in `/etc/zakura-fleet-watchdog/known_hosts`. Fleet polls never
wait for a probe; the main thread alone applies results and owns state.
The lane passes `height_max_drift = 10` from that target explicitly, so a host
env file cannot loosen monitoring unnoticed. Validation runs parity with the
same explicit limit.

- The compatibility watchdog alerts on the first failure except during startup,
  which gets 15 minutes from its first failed check to end in a pass. Mainnet
  restarts took 11–12 minutes on December 14. A failed check counts as startup
  when zcashd returns HTTP 500 with RPC code `-28`, or when systemd shows that
  `zakurad-compat.service` was restarted on request within the last 15 minutes
  and the pair hasn't passed since. Unattended upgrades request that restart so
  the node loads patched libraries. After a crash, systemd shows a failed result
  or an automatic restart, so a crash still alerts at once. systemd doesn't see
  zakurad restart a crashed zcashd, which is why a pass ends the startup. The
  fleet watchdog applies the same minimum threshold to the `zcashd-compat`
  downtime while it reports warmup. Both timers include time under the
  deployment mute. Other errors use the usual alert rules. Only a complete,
  valid pass resolves a compatibility incident.
- An SSH timeout or failure, a missing checker, or malformed, stale, oversized
  or mismatched output is a monitoring failure. It can open or continue an
  incident but never recovers one.
- Results retain the worker's actual completion time. Queue consumption checks
  age again (at most the configured probe timeout, 120 seconds by default),
  using a monotonic clock as well as local/remote timestamps. Delayed or
  overrunning passes cannot clear incidents or qualify as fresh acceptance
  evidence; one-shot reads also preserve queue age.
- Checker outcomes must echo the requested height-drift limit exactly;
  mismatches are monitoring failures and cannot recover an incident.
- Messages name the host, explain the problem, and show one short observation
  time. Peer failures show the actual and expected peer count; drift failures
  show the height gap, limit and node heights. Recovery says the nodes are back
  in sync. SSH addresses, internal check names and unrelated measurements stay
  out of Slack; the full sanitized result remains in local probe telemetry.
- Incidents live in `compatibility`, probe telemetry in `compatibility_probes`
  and undelivered messages in `compatibility_pending_delivery`, separate from
  the fleet namespaces. Delivery reuses the fleet lane's batching, checkpointing
  and retry, so a Slack outage delays but never drops an alert or recovery.
- Only the compatibility marker
  `/run/zakura-watchdog/deployment-suppressed-until` on `zakura-compat`, written
  by deploys that restart `zakurad-compat`, mutes this lane. A marker more than
  1200 seconds ahead, or not a whole Unix timestamp, is ignored. Probes keep
  running; queued alerts and recoveries are retained without delivery or
  acknowledgement until suppression expires or a valid probe clears it. The
  last bounded window survives restart and missing or unavailable probes.
  A failure that outlives the marker alerts on the next probe. The fleet
  marker on `us-east-0` does not mute this lane.

### Deployment

Regular mainnet deploys install the fleet watchdog as a versioned release under
`/opt/zakura-fleet-watchdog/releases/<sha>` with `current`,
`zakura-cluster-watchdog.py` and `fleets.toml` symlinks. They keep the live unit
and its drop-ins (including the Mac comparison settings), state and every
non-Slack env setting, and replace the webhook (env mode 600) only when the
secret is provided. They refresh the checker on `zakura-compat` before activating
the fleet release when the lane is enabled or `zakura-compat` is being deployed.
A checker refresh failure
fails deployment and leaves the existing fleet release and service unchanged.
Neither path retires the Rust watchdog.

`zakura-mainnet-deploy.yml` with `operation=monitoring`, `node=zakura-compat`
and `ref=<full tested SHA>` runs one explicit stage of
`zakura-monitoring-deploy.py` at a time. No stage builds, installs, stops or
restarts `zakurad` or `zcashd`, or touches the dashboard or gateway.

Before dispatch, provision the repository-level GitHub Actions secret
`ZAKURA_COMPAT_SSH_KNOWN_HOSTS` with a valid `known_hosts` entry for
`159.203.113.196`, verified through an independent trusted host console or
existing operator trust store. Keep the verified entry in Infisical and mirror
it to the repository secret; no environment-specific host-key setting is needed.
This is a public SSH host key, not a private credential. The workflow fails
before contacting the host if this secret is
missing, malformed or names another host. It never trusts a fresh network scan.
The same entry authenticates deployment SSH and is installed for fleet probes;
rotate it only after independently verifying a host key change.

| Stage | Effect |
| --- | --- |
| `status` | Read-only summary of both hosts |
| `install` | Checker release on `zakura-compat` (`/opt/zakura-monitoring`, staged only), env seeded from the Rust watchdog's checker settings, fleet release staged, host key pinned |
| `validate` | Service-context probe of the staged checker, Rust/Python parity (`SENTRY_DSN` unset, using a digest-verified archived Rust binary after retirement) and the shipped synthetic tests on both hosts; record successful validation |
| `cutover` | Require validation for both staged releases, back up fleet state, activate both releases, enable the lane, restart only `zakura-fleet-watchdog`, wait for a passing live probe |
| `soak` | Observe probes, height advancement and service health for at least 30 minutes; persist successful evidence for this cutover |
| `slack-test` | Opt-in: one labeled failure and recovery to `#zakura-alerts` from temporary state |
| `finalize` | Requires matching active release SHAs, a fresh passing live probe and recorded 30-minute soak success for this cutover; stops `zakura-watchdog` and moves its unit, binary and env to `/var/backups/zakura-monitoring/` |
| `rollback` | Disables the lane, restores the previous fleet and checker releases, restores the Rust watchdog if finalized; nodes are untouched |

Installation leaves both live release paths unchanged, including subsequent
rollouts with the compatibility lane already enabled. Validation uses the staged
checker path and records the four passing checks under each host's release root
in `validation/<SHA>.json`, bound to the verified release manifest. Cutover
rejects absent, failed, wrong-release or changed-file proof before activation.
Rerunning validation invalidates previous success before checking again.
Retirement writes the artifact manifest before the first move, so rollback can
resume after interrupted retirement. Rollback also requires an active fleet
watchdog and continues remote restoration even if that service check fails.

Cutover starts a new acceptance generation in
`/opt/zakura-fleet-watchdog/acceptance.json`, separate from incident state and
pending deliveries. A successful soak records its release SHA and measured
elapsed time. Missing, failed, shorter, or earlier-cutover evidence cannot
qualify finalization. Repeating cutover invalidates previous acceptance proof.
The standalone acceptance tool permits shorter observations for diagnostics;
the deployment stage requires at least 1800 seconds. If the archived Rust
reference is missing or its digest does not match, parity still fails.

Checker uploads use unique root-owned private temporary directories and
exclusive file creation; predictable paths under `/var/tmp` are never reused.
Finalization requires the fleet watchdog service to be active immediately
before the Rust watchdog is retired.

Monitoring dispatches cannot run the Mac source, build or operation jobs, even
when an invalid Mac target is selected.

Retirement aborts before moving artifacts if stopping the Rust service fails.
Service reload or restart failures fail the workflow. Rollback retains its
original release target across retries, including partial rollback failures.
Rust restoration also resumes partially moved files after verifying their
hashes; it records completion only after the service starts successfully.
Operator edits to restored files are preserved and cause a failed retry.

Each run uploads `monitoring-evidence.json` with the commit, package and
manifest digests, run URL and per-step results. Record any Slack message links
from the channel by hand; webhooks do not return them. To restore the
pre-cutover fleet state too, run on `us-east-0`:

```bash
python3 deploy/runner/zakura-monitoring-deploy.py rollback --sha <sha> \
  --known-hosts <pinned known_hosts> \
  --restore-state /var/lib/zakura-fleet-watchdog/backups/state-<stamp>.json
```

The acceptance tool also runs directly from an installed release, for example:

```bash
python3 /opt/zakura-fleet-watchdog/current/zakura-monitoring-acceptance.py synthetic
python3 /opt/zakura-fleet-watchdog/current/zakura-monitoring-acceptance.py soak --duration 1800
```

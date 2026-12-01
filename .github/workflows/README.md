# Zakura CI/CD Architecture

This document describes Zakura's GitHub Actions automation: what each workflow does, when it runs, and how the pieces fit together.

All automation runs on GitHub Actions. It falls into four domains:

1. **Merge-gating CI** on GitHub-hosted runners (lint, tests, docs).
2. **The release pipeline** (protected tag creation, asset builds, Docker images).
3. **Fleet operations**: deploying and testing real nodes on DigitalOcean droplets via self-hosted deployer runners.
4. **Fork maintenance**: triaging upstream Zebra PRs.

> **History**: Zakura inherited an extensive Google-Cloud-based CI/CD system from upstream Zebra
> (GCP integration-test VMs, cached state disks, MIG-based continuous delivery). That system has
> been fully decommissioned; the last remnants were removed along with this document's rewrite.
> No workflow uses GCP. Node-fleet automation targets DigitalOcean and a fixed set of
> SSH-reachable hosts instead.

## Python dependencies

All Python packages are declared in `scripts/pyproject.toml` and resolved into
one `scripts/uv.lock`. Virtual environments live in `scripts/.venv`, keeping
Python tooling artifacts out of the repository root. Use uv 0.11.8 and Python
3.12. The `release` group contains the
storage client; `test` includes it and the YAML test parser; `docs` contains
codespell. Standard-library-only services still run with their system Python.

From the repository root:

```bash
# Install a complete, locked test environment, without building source packages.
uv sync --project scripts --locked --no-build --only-group test
source scripts/.venv/bin/activate

# Add a direct dependency to its owning group, then review both changed files.
uv add --project scripts --group test 'package-name==reviewed-version'

# Update a transitive package without upgrading unrelated packages.
uv lock --project scripts --upgrade-package package-name

# Audit every group for Linux and macOS on both supported architectures.
bash scripts/check-python-dependencies.sh
```

For a pinned direct dependency, update its version with `uv add --group` rather
than only updating the lock. Use `--only-group release` or `--only-group docs`
for those consumers. Switching groups removes packages outside the selection.
Do not add separate requirements files, inline script dependencies, or unpinned
installation commands. Dependabot maintains the uv project under `scripts/` weekly, with a
seven-day cooldown for routine updates and at most two open update PRs.

The required `test success` check includes Python dependency security on every
PR and merge-queue entry, on Python or dependency changes pushed to `main`, and
nightly. The audit and policy tests remain required in temporary CI mode.
Python-only changes do not enable Rust builds through the unit workflow's change
detector. Existing CI alerts cover failures on `main` and nightly runs.
Release-state promotion also requires an audit of the same workflow commit,
without exposing storage credentials to that job.

The audit fails on vulnerabilities, stale locks, or advisory-service errors and
uploads its console report even on failure. No advisories are ignored. uv's
audit command is experimental in the pinned version; dependency-policy tests
exercise its real OSV interface against a local service, including transitive
vulnerabilities, platform markers, and service outages. This version conservatively
audits all reachable locked packages even when target selectors are supplied.
Tool upgrades must keep
those tests passing. Hashes and known-vulnerability checks do not establish that
a package is free of undiscovered bugs or malicious behavior.

## Merge-gating CI

These workflows run on pull requests, pushes to `main` / `feat/**` / `release/**`, and (where noted) in the merge queue. `merge_group` triggers ignore path filters, so queued merges are always revalidated against the latest `main`.

| Workflow | What it does | Triggers |
| --- | --- | --- |
| `lint.yml` | Clippy, rustfmt, `cargo deny`, feature checks. A nightly scheduled run adds the expensive non-gating unused-deps lint. | PR/push on lint-relevant paths; merge queue; nightly; manual |
| `tests-unit.yml` | Unit-test suite via `cargo nextest` on an OS matrix. Nightly run covers release mode. Also runs `scripts/check-crate-publish-graph.sh` so a skipped dependent whose crates.io index manifest still pins an old major cannot merge, and, nightly and on manual dispatch only, lints and tests `zakura-rt`, `zakura-scheduler`, `zakura-sim` and `zakura-network`'s header-sync scheduler tests under `--cfg zakura_sim`, and runs the `zakura-rt` and `zakura-scheduler` sim tests in release mode and under AddressSanitizer. Pull requests with Rust changes, pushes and the merge queue only compile-check the simulator build (`sim-check`, about 2 minutes). The simulator suites never run there. The planted bypass patches and the fuzz targets' seeds live in the QA store, so the joint-run droplet checks them (`deploy/mutation-joint/README.md`). | Every PR (self-gated by a `changes` job); push on Rust/Python/dependency paths; merge queue; nightly; manual |
| `test-crates.yml` | Builds each workspace crate standalone under its feature combinations. | PR/push on crate-relevant paths; merge queue; manual |
| `semver-checks.yml` | Runs semver checks for affected publishable crates. | Every PR; push on semver-relevant paths; merge queue; manual |
| `test-docker.yml` | Builds the production runtime image once, then smoke-tests its packaged binaries, privilege drop, default startup, and combined config overrides. | PR/push on Cargo, Docker, `zakurad`, or runtime-config paths; weekly; manual |
| `zakura-e2e.yml` | The heaviest PR-path job, isolated in its own workflow: regtest docker-compose end-to-end gate, multi-node testkit test, block-sync fuzz on every push to `main`, and long four-node modes nightly. PR runs are gated by a `changes` job or the `run-zakura-e2e` label. | PR/push (self-gated), merge queue, nightly, manual |
| `docs-check.yml` | markdownlint, codespell, and lychee checking of links between repository files over all Markdown. External links are left to `external-links.yml`. | PR/push on Markdown paths |
| `external-links.yml` | Checks external Markdown links with lychee and fails only for a link that has been broken on every daily run for 7 days, so short outages of linked sites never alert. The failure history is kept in the Actions cache. | Daily, manual |
| `legacy-pages.yml` | Validates the legacy Pages redirect to the canonical download page. Publishing requires a manual run from `main`. | PR/push on redirect paths, manual |
| `changelog.yml` | Requires one fragment for Rust/Cargo.toml PRs and tests release assembly. | Every PR/push/merge group |
| `coverage.yml` | llvm-cov + nextest coverage uploaded to Codecov. A 120-minute instrumented build, kept off the PR path. | Push to `main`/`release/**`, nightly, manual |
| `benchmarks.yml` | Criterion benchmarks. Runs on PRs carrying the `C-benchmark` label; results publish to the dashboard data on `gh-pages/dev/bench`. | Labeled PRs, manual |
| `zcashd-compat-regtest.yml` | zcashd interoperability regtest suite (spawns fresh `zakurad` + `zcashd`, no external infrastructure), once with today's pool and once with the pool core. Runs for changes to the compatibility code, tests, manifest, or pool core. | PR on relevant paths, nightly, manual |

## Release pipeline

- **`create-release.yml`** — the only supported path for creating `v*` release tags. For a normal release, it dispatches the advisory Mainnet VCT handoff canary, deploys the release commit to `us-east-0`, and calls `release-binaries.yml` to build and verify every asset. The protected-environment approval waits only for validation and asset staging, so the start canary remains visible in the same workflow without delaying approval. Start-canary infrastructure or reliability failures are advisory; a failed canary rolls `us-east-0` back to its previous binary first. Emergency source-first releases skip the canaries and pre-tag asset build. See the release runbook before using it.
- **`release-binaries.yml`** — builds and publishes `zakurad` release assets and Docker images when a `v*` tag is pushed. Also callable from `create-release.yml` for pre-tag staging, and manually dispatchable to repair assets on an existing tag. The canonical repository uses Depot builders by default; set the `RELEASE_BUILD_BACKEND` repository variable to `github` for an immediate fallback. Gated on the tag matching the `zakura` package version.
- **`release-ai-review-request.yml` / `release-ai-review.yml`** — advisory, read-only AI review of the full tag-to-release-PR diff. Runs when an internal release PR becomes ready and on later pushes, or manually on drafts. OpenAI and an OpenAI-compatible Abliterated endpoint share configurable prompts and a $25 estimated API budget. Reports coverage gaps and updates one PR comment; it does not compile reviewed code, send alerts, or gate releases. See [configuration and live acceptance](../release-review/README.md).
- **`release-drafter.yml`** — manual: compiles PR titles since the last release
  into a draft GitHub release note.
- **Changelog assembly** — `make prepare-release-changelog` consumes reviewed
  PR fragments into the versioned root changelog before the release PR runs
  the protected release gate.
- **`prepare-release-pr.yml`** — manual: mechanically prepares a release PR for a given tag (crate bumps chosen by `cargo-semver-checks` against the base tag, zakura version, lockfile, config fixture, end-of-support floor, changelog assembly via `scripts/prepare-release.sh`), verifies with `make pre-release`, and opens a draft PR through the release GitHub App. Judgment items (bump-level review, end-of-support halt height via `#zakura-collab` or Dev/Sean, changelog curation) stay with the reviewer and are gated by `release-pr-readiness.yml`; a `dry_run` input uploads the diff as an artifact instead of opening a PR.
- **`update-release-state.yml`** — manual + weekly: imports the newest Mainnet release-state bundle from the release-state publisher — checkpoint list, VCT frontier, subtree roots, and historical frontier grid, digest-verified and append-only over the committed files — and opens a draft PR for human review. End-of-support changes belong to release preparation. Release creation itself never fetches from R2; `make pre-release` validates only the committed state.
- **`update-testnet-checkpoints.yml`** — manual + weekly: generates new Testnet checkpoints with `zakura-checkpoints` RPC mode on the `zakura-testnet-deployer` runner, cross-checks each hash against the other Testnet fleet nodes, and opens or refreshes one draft PR (branch `release/testnet-checkpoint-update`) from a GitHub-hosted job through the release GitHub App. Exits green with no PR when there are no new checkpoints; a `dry_run` input skips the PR.

## Fleet operations (DigitalOcean)

Deploys are manual, SSH-based, and run from self-hosted deployer runners; there are no cloud-managed instance groups.

- **`zakura-mainnet-deploy.yml`** — manual, binary-only deploy across the mainnet fleet. Builds `zakurad` natively on the `zakura-mainnet-deployer` runner, then installs it host-by-host with `deploy/deployer/deploy.py`. Node configs, identities, and chain state are deliberately left untouched; the previous binary is kept as `.bak`.
- **`zakura-testnet-deploy.yml`** — the same for the testnet fleet, from the `zakura-testnet-deployer` runner.
- **`zakura-mainnet-rollback.yml`** — emergency rollback for a single mainnet node: captures diagnostics, restores `<bin_path>.bak`, restarts the service.
- **`zakura-continuous-sync.yml`** — twice-hourly audit (plus manual deploy/status/resume actions) of the continuous genesis-sync fleet, which permanently re-syncs from genesis to catch sync regressions.
- **`zakura-pr-node.yml`** — reusable ephemeral real-node test of a PR or ref: boots a droplet from the pre-baked image, attaches a chain-state snapshot clone (`tip`, `pre-checkpoint`, `vct-handoff`, `sandblast`, or `genesis`), builds the branch incrementally, runs it, and posts a metrics summary as a PR comment. `pre-checkpoint` picks the highest retained snapshot below the branch's max checkpoint, then starts the node normally so supported database upgrades run automatically. The monitor checks the restored finalized height recorded during startup after upgrades and before networking starts; missing or ambiguous startup evidence fails the run. `vct-handoff` instead requires a dedicated Mainnet approach fixture below C and never substitutes an ordinary snapshot. Both modes fail unless C is finalized, the best chain reaches C+1, and `state.vct.fast_path.hit` confirms a successful Zakura `tree_aux` commit. The pre-commit `state.vct.fast.block.count` counter is retained only for diagnostics.
- **`zakura-pr-node-bake.yml`** — bake in `nyc1` and `sfo3`, weekly and when provisioning changes merge to `main`, of the golden PR-node droplet image (build deps, warm cargo cache), per-network chain-state volume snapshots, and an optional dedicated Mainnet pruned snapshot 100 blocks below the current VCT handoff. Set `rebuild_approach_from_sandblast` on a manual dispatch to build that rare fixture forward from the retained historical archive; ordinary weekly bakes copy a disposable clone of the closest retained dedicated approach fixture into each region and verify its height with the new binary. Ordinary snapshots are named with `-finalized-h<height>` only after the baked binary reads the restored database successfully; publisher metadata heights are diagnostic because they can include non-finalized blocks. A rebuilt approach fixture must also reopen at its expected height. Mainnet and standard Testnet tip states use the publisher’s `mainnet-pruned/latest.json` and `testnet-pruned/latest.json` manifests; override them with `ZAKURA_PR_NODE_TIP_LATEST_JSON` and `ZAKURA_PR_NODE_TESTNET_LATEST_JSON`, respectively. The bake validates the network, pruned kind, checksum, and database-version metadata before download, then reads the restored finalized height with the baked binary. The historical Ironwood catalog is not used for standard Testnet. Each region can complete independently. Failed bakes alert Slack; the reaper sends one daily alert when a regional image is missing or older than 14 days.
- **`zakura-pr-node-reaper.yml`** — hourly TTL cleanup backstop for PR-node resources. In each region it keeps two images, six Mainnet state generations, three Testnet generations, and two dedicated approach generations. It also pins the highest ordinary and dedicated Mainnet fixture below the current handoff. Fresh artifacts get a one-day grace period. Branch-bake `zakura-pr-validation-*` images and snapshots are deleted seven days after creation.
- **`zakura-vct-handoff-canary.yml`** — daily, manual, reusable, and release-state-PR Mainnet test that forces the Zakura P2P `tree_aux` path from a dedicated approach fixture (`vct-handoff` mode) and exits after C is finalized and the best chain reaches C+1 with a successful VCT commit. Failures alert `#zakura-alerts` with their phase; the release producer adds only missing labels, and unrelated label additions do not start another canary; trusted same-repository `A-release-state` PRs run the crossing as a PR check, while normal releases dispatch it as an advisory check.

These workflows use the helper scripts in `.github/workflows/scripts/` (`pr-node-bake.sh`, `pr-node-run.sh`, `pr-node-monitor.py`).

After initially deploying this automation, manually dispatch the PR-node bake
with `rebuild_approach_from_sandblast` enabled. This creates the first
`zakura-vct-approach-mainnet-*` snapshot without depending on rollback data
that pruned state snapshots do not retain.

Droplet lifecycle is shared, not copy-pasted, through the composite actions in `.github/actions/`:

- **`do-cli`** — installs the pinned `doctl`, authenticates it for the rest of the job, and optionally writes the fleet SSH key to `/tmp/do_ssh`.
- **`do-droplet`** — resolves the newest `zakura-pr-node-*` baked image (or an exact `image_id`) and optionally clones either the newest network state or an exact volume snapshot, then creates the tagged droplet. Outputs `id`, `ip`, `region`, `size`, `image_id`, `state_snapshot_id`, `snapshot_height`, `volume_id`, and `volume_name`. Selection and lifecycle code is shared with image baking in `scripts/do_provision.py`. The exact selected resources are recorded in `provisioning.json`.
- **`do-wait-ssh`** — polls a new droplet until it accepts SSH. Give the step an `id` if teardown needs to distinguish "unreachable" from "ran".
- **`do-teardown`** — best-effort delete of a droplet and its volumes, recovering missing IDs from deterministic names and retrying volumes while the detach settles. Never fails a job; `enabled: false` keeps the resources and says so.

`do-droplet` has three explicit policies:

- `fixed` uses exactly the requested size. Benchmarks also pin `nyc1` so their legs cannot silently change hardware class or region.
- `correctness` prefers the requested size, then chooses catalog sizes with at least its CPU and RAM, enough image disk, and an hourly price at most $0.50. This permits shared CPUs for correctness tests; the existing time limit still applies.
- `bake` uses stock Ubuntu and blank state volumes, with the same resource rules plus an exact 100 GB root disk. This prevents a fallback bake from making the image incompatible with 100 GB runtime machines.

Runtime regions are tried in order (`nyc1,sfo3,nyc3`). Only regions with an available compatible image and the requested state are eligible. An explicit artifact ID is never substituted. Pre-checkpoint selection requires a known height strictly below C; the restored finalized height is still checked independently from the node's startup log after automatic database upgrades and before sync advances it. Each run uses a fresh log file, and the recorded height must match the snapshot label. Older ordinary snapshots without the `-finalized-h<height>` marker remain usable for tip and sandblast tests, but are excluded from automatic and exact-ID handoff selection. Dedicated approach fixtures remain eligible and are checked again on restore. The VCT canary selects only dedicated approach fixtures, including an exact-ID validation approach fixture when explicitly supplied. A missing regional fixture fails provisioning instead of falling back to an ordinary snapshot. The restored height check proves the start height, not whether the saved frontiers are frozen. Runtime evidence remains required. Retention uses the same eligibility rules so an old publisher-tip label cannot displace a verified fixture. After merging a bake change, validate the new regional artifacts by exact ID and run the current-checkpoint canary; a successful bake alone does not prove a handoff.

Within each region, the newest image is tried first. Older retained images add fallback sizes when their smaller disk requirement permits machines that the newer image cannot use. Each size is tried once per region with its newest compatible image.

The provisioner only retries an explicitly rejected capacity request. Ambiguous creation errors recover deterministic resource names and clean up instead of issuing another create. Workflow teardown and the hourly reaper remain cleanup backstops. Regional retention is essential: a global newest-two policy could delete the only image or approach fixture in the fallback region.

Bakes on a branch write `zakura-pr-validation-*` artifacts, which scheduled jobs never select. The workflow uploads their exact IDs for explicit `image_id`/`state_snapshot_id` PR-node validation. The reaper deletes them seven days after creation, so finish validation within that window. Only a bake on `main` publishes the ordinary artifact names. Manual `notify=false` and PR-node `post_comment=false` allow quiet validation.

State downloads resume across bounded connections until one shared deadline, four hours after the bake script step starts. Compilation and earlier downloads consume that same budget. Each connection lasts at most ten minutes, with its timeout and retry delay shortened near the deadline. The seven-hour job reserves the remaining three hours for extraction, fixture copying, snapshots, and cleanup. This permits slow but viable downloads without an attempt-count cap; it cannot make an archive that needs days fit into the job.

To validate a change, run the provisioning regression tests and a read-only catalog plan, then bake both regions on the branch. Run a pre-checkpoint PR-node test against each region's exact artifact IDs with the Zakura P2P stack and immediate teardown. Verify finalized C, best height C+1, VCT activity, and cleanup before promoting the code. A successful fallback catalog plan alone is not a successful handoff test.

For handoff runs, artifacts include `samples.jsonl`, the last successful `metrics.prom` scrape, structured header/block-sync traces, and the node log. Two consecutive successful scrapes showing finalized C without a successful VCT commit stop the run early as failed. A scrape error resets that early-stop check. The successful-commit counter increments after the state write, unlike the fast-block counter. Together with finalized C, progress above C, and no restart, it proves the handoff path ran: a successful fast commit below C freezes the frontiers, and the writer cannot return to ordinary recomputation until the frontier checks at C succeed. A snapshot name alone never satisfies the pass condition. Use `pre-checkpoint` with an exact ordinary snapshot ID to investigate the ordinary-to-VCT transition separately.

## Conventions

- **Merge queue, not Mergify.** PRs land through GitHub's native merge queue; `lint.yml`, `tests-unit.yml`, `test-crates.yml`, `semver-checks.yml`, and `zakura-e2e.yml` re-run on every queued entry via `merge_group`.
- **Required PR checks.** `test success` and `semver-checks` are required. `tests-unit.yml` therefore triggers on every PR: its lightweight `changes` job detects test-relevant paths, the heavy jobs skip on irrelevant PRs, and its always-running `re-actors/alls-green` summary reports exactly once. `semver-checks.yml` also triggers on every PR, selecting affected publishable crates and reporting success without heavy package jobs when none are affected. Keep its summary required in the repository ruleset, and keep the workflow enabled in temporary CI mode. `lint.yml` and `test-crates.yml` retain workflow-level PR path filters and are advisory checks. `zakura-e2e.yml` remains independently self-gated. When changing the unit workflow's relevant paths, update both its `push.paths` globs and its `changes` filter. Keep `allowed-skips` limited to jobs whose documented `if:` conditions deliberately skip them; update the detector, job conditions, and summary together. There is no separate patch workflow to keep in sync. The `crates.io publish graph` job is in this workflow for that reason: semver-checks cannot see a dependency major underneath unchanged type names, and an advisory workflow would not keep `main` publishable.
- **Crate inputs are broader than Rust source.** Keep `crates/**` in the lint, unit-test, and crate-build relevant-path sets. Crates consume non-Rust build and test inputs including verifying keys, protobufs, snapshots, checkpoints, and test vectors; narrowing this to `*.rs` and Cargo manifests would let those inputs change without running the affected checks. Keep `rust-toolchain.toml` in the lint paths as well because the supply-chain job's Rust setup consumes the repository toolchain file.
- **Label-gated heavy jobs.** `C-benchmark` runs benchmarks on a PR; `run-zakura-e2e` forces the e2e suite on a PR that wouldn't otherwise trigger it.
- **Failure alerts.** `ci-alerts.yml` posts to `#zakura-alerts` each time a watched workflow fails on `main`, naming the failed jobs and, for a push, the commit. A passing run posts nothing, so check CI to see a fix land. Every scheduled or branch-push workflow must appear in the watch list or have a documented exception in `scripts/test_ci_alert.py`. The coverage test parses all workflow files and runs when any workflow changes. Tag-only release pushes, PRs, and manual runs are outside the central alert policy. The bake and VCT canary have their own failure alerts. Continuous-sync failures alert unless the audit is the sole failure and confirms that its notifications were delivered or intentionally suppressed. Its existing incident cache and reminder interval still control repeated fleet alerts. The upstream triage pilot remains explicitly muted. The reaper is watched because its separate stale-image alerts do not report failed cleanup runs. Steps marked `continue-on-error` cannot trigger an alert, because their run still passes. Dispatch the workflow manually to post a test message.
- **Cancelled runs.** In the CI workflows, a new push to a pull request cancels that PR's previous run, and every other event uses `github.run_id` in its `concurrency` group, so CI runs on `main` never cancel each other: GitHub marks a commit red when any of its checks was cancelled. Use the same keys in new CI workflows. Deploy workflows that must not overlap, such as `zakura-mac-cranelift.yml`, queue instead. A run can still be cancelled by hand; the `... success` summary jobs then skip instead of reporting failure, and `ci-alerts.yml` ignores the run. Pull requests and the merge queue still report a cancelled run as failed, because GitHub counts a skipped required check as passed. Give a new summary job the same `if:`.
- **Fork PRs.** Repository secrets and variables are not available to workflows on PRs from forks, so fleet and PR-node workflows are dispatch-only from this repository.
- **Mainnet checkpoints arrive through the release-state pipeline.** `update-release-state.yml` imports a publisher-produced bundle and opens a draft PR; nothing merges or ships from it automatically, and checkpoint PRs remain consensus-critical and need careful review. The manual [`zakura-checkpoints` instructions](../../crates/zakura-utils/README.md#zakura-checkpoints) cover Testnet updates and diagnostics, and are what the publisher itself runs. Do not hand-append RPC-mode output to the Mainnet list: it would land off the deterministic selection grid the import checks against.

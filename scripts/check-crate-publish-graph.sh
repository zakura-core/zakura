#!/usr/bin/env bash
# Verify that publishing the workspace's changed crates leaves a sound
# dependency graph on crates.io.
#
# Under changed-crates-only publishing, a crate already published at its
# workspace version is not republished — its dependents resolve against the
# manifest on the index, not the local one. The workspace packaging overlay
# (scripts/check-crate-packaging.sh) always resolves against local
# manifests, so it cannot see that difference. This check can: it computes
# the real publish set (workspace crates whose exact version is absent from
# the index) and dry-run-publishes exactly that set, so every
# already-published crate resolves from the live index.
#
# A skipped crate's index manifest can break the graph two ways, and cargo
# reports only one of them:
#
#   - Unresolvable: the index copy pins a requirement in the same
#     semver-compatible class as a version being published but unable to
#     select it. This is how v1.1.0-rc0 failed — index zakura-node-services
#     3.0.0 pins zakura-chain ^3.0.0, which never selects the prerelease
#     3.1.0-rc0, and no single zakura-chain 3.x satisfies both requirement
#     forms. The dry-run publish fails loudly.
#
#   - Duplicated: the index copy pins a different semver-compatible class
#     (an old major). That is not a resolution failure: cargo selects both
#     majors side by side, the dry-run succeeds, and consumers get two
#     copies of the crate with mismatched types between them. --no-verify
#     never compiles anything, so no build error surfaces either. Caught
#     here by reading the Cargo.lock cargo writes into each packaged
#     archive: every workspace crate appearing in any packaged lock must
#     resolve at its workspace version.
#
# Fix either by patch-bumping the pinning dependents in the same PR
# (scripts/prepare-release.sh plans these as "cascade" rows at release
# time) or, for a GitHub-only release candidate, by using the override
# below.
#
# Every publishable workspace crate must also have an initial publication
# on crates.io before merging: Trusted Publishing cannot create new crate
# entries. Pending version bumps are allowed. The GitHub-only override
# does not bypass the initial-publication requirement.
#
# It also sizes each workspace version against the index: a version more
# than one release step (patch/minor/major) above the crate's newest stable
# release means two bumps stacked in one publish cycle — the semver-checks
# gate is satisfied by the first bump and cannot see the second, and the
# skipped number becomes permanent once published. Override a deliberate
# skip with ZAKURA_ALLOW_OVERSIZED_VERSION_BUMP=1.
#
# Requires network access (sparse index queries plus a registry-backed
# dry-run publish). No crates.io token is needed; nothing is uploaded.
#
# Step 5 of `make pre-release` checks the registry graph before release.
#
# Emergency override for a deliberately GitHub-only release: export
# ZAKURA_ALLOW_UNPUBLISHABLE_CRATE_GRAPH=1 to downgrade either failure to a
# warning, and note the override in the release PR. Do not set this in
# ordinary PR CI.
#
# Usage:
#   ./scripts/check-crate-publish-graph.sh
set -euo pipefail

for cmd in cargo curl git jq tar; do
  command -v "$cmd" >/dev/null || { echo "Missing required tool: $cmd" >&2; exit 1; }
done

tool_root="$(cd "$(dirname "$0")/.." && pwd)"
repo_root="${ZAKURA_REPO_ROOT:-$tool_root}"
[ -f "${repo_root}/Cargo.toml" ] || {
  echo "ZAKURA_REPO_ROOT has no Cargo.toml: ${repo_root}" >&2
  exit 1
}
cd "$repo_root"

# The library is linted as a standalone shellcheck input in lint.yml.
# shellcheck source=scripts/lib/crates-index.sh disable=SC1091
. "${tool_root}/scripts/lib/crates-index.sh"

allow_unpublishable="${ZAKURA_ALLOW_UNPUBLISHABLE_CRATE_GRAPH:-0}"

# Shared tail for both failure shapes: how to fix, then the documented
# GitHub-only override.
finish_unpublishable() {
  cat >&2 <<'EOF'

Fix:
  - Patch-bump each pinning dependent so its rewritten requirements
    actually publish. A crate already at its published version is skipped,
    and dependents resolve the index copy — local-only requirement edits
    never ship. Between releases, that bump belongs in the same PR that
    moved the requirement. At release time, scripts/prepare-release.sh
    plans these as "cascade" rows.
  - For a deliberately GitHub-only release candidate, export
    ZAKURA_ALLOW_UNPUBLISHABLE_CRATE_GRAPH=1 (or check the
    allow_unpublishable_crate_graph input when dispatching the Create
    release workflow). Note the override in the release PR and do not
    publish crates.
EOF
  if [ "$allow_unpublishable" = 1 ]; then
    echo >&2
    echo "WARNING: ZAKURA_ALLOW_UNPUBLISHABLE_CRATE_GRAPH=1 — continuing despite an unpublishable crate graph; do not publish crates for this release." >&2
    exit 0
  fi
  exit 1
}

allow_oversized="${ZAKURA_ALLOW_OVERSIZED_VERSION_BUMP:-0}"
oversized=0

# version_le A B — 0 when stable version A <= B (both bare x.y.z).
version_le() {
  local a_major a_minor a_patch b_major b_minor b_patch
  IFS=. read -r a_major a_minor a_patch <<<"$1"
  IFS=. read -r b_major b_minor b_patch <<<"$2"
  if [ "$a_major" -ne "$b_major" ]; then [ "$a_major" -lt "$b_major" ]; return; fi
  if [ "$a_minor" -ne "$b_minor" ]; then [ "$a_minor" -lt "$b_minor" ]; return; fi
  [ "$a_patch" -le "$b_patch" ]
}

# check_version_level CRATE VERSION — flag a workspace version more than one
# release step above the crate's newest stable release (yanked numbers stay
# taken, so they count). Semver-checks passes once one bump covers a cycle's
# changes, so nothing else notices a second bump stacked in the same cycle
# (7.0.0 -> 8.0.0 -> 9.0.0 with no publish in between) until the skipped
# number is burned by a publish. Versions at or below the newest stable
# pass: equality is the publish-time skip, and an older release line's
# hotfix branch legitimately trails the index.
check_version_level() {
  local crate="$1" version="$2" base versions latest="" v major minor patch
  base="${version%%[-+]*}"
  versions="$(crates_index_versions "$crate")" || {
    echo "ERROR: could not query the crates.io index for ${crate}." >&2
    exit 1
  }
  while IFS= read -r v; do
    case "$v" in *-* | '') continue ;; esac
    v="${v%%+*}"
    if [ -z "$latest" ] || version_le "$latest" "$v"; then latest="$v"; fi
  done <<<"$versions"
  # No stable release yet: nothing to size the bump against.
  [ -n "$latest" ] || return 0
  if version_le "$base" "$latest"; then return 0; fi
  IFS=. read -r major minor patch <<<"$latest"
  case "$base" in
    "$((major + 1)).0.0" | "${major}.$((minor + 1)).0" | "${major}.${minor}.$((patch + 1))") return 0 ;;
  esac
  # The node binary can ship on GitHub without a crates.io upload. Its next
  # patch follows that release when the tag contains the matching package.
  if [ "$crate" = zakura ]; then
    IFS=. read -r major minor patch <<<"$base"
    if (( patch > 0 )); then
      local previous="${major}.${minor}.$((patch - 1))"
      if git show "refs/tags/v${previous}:crates/zakurad/Cargo.toml" 2>/dev/null |
        awk -v expected="$previous" '
          /^\[/ { package = ($0 == "[package]") }
          package && $1 == "name" && $3 == "\"zakura\"" { node = 1 }
          package && $1 == "version" && $3 == "\"" expected "\"" { version = 1 }
          END { exit !(node && version) }
        '; then
        echo "  zakura@$base follows tagged binary release v$previous"
        return 0
      fi
    fi
  fi
  printf 'ERROR: %s is at %s, more than one release step above its newest stable release %s; collapse the pending bumps into a single step\n' \
    "$crate" "$version" "$latest" >&2
  oversized=1
}

metadata="$(cargo metadata --format-version 1 --no-deps)"

# `publish` is null for publishable crates and `[]` for `publish = false`.
publishable="$(jq -r '
  .packages[]
  | select(.publish == null or (.publish | length) > 0)
  | [.name, .version] | @tsv
' <<<"$metadata")"

# The only versions cargo may resolve for workspace crates in any packaged
# lockfile — the assertion below compares against this.
declare -A workspace_version=()
while IFS=$'\t' read -r crate version; do
  [ -n "$crate" ] || continue
  workspace_version["$crate"]="$version"
done <<<"$publishable"

# Workspace-internal requirements by crate, for the divergence advisory.
local_internal_reqs="$(jq -r '
  .packages[]
  | .name as $pkg
  | .dependencies[]
  | select(.path != null and .kind != "dev")
  | [$pkg, .name, .req] | @tsv
' <<<"$metadata")"

publish_set=()
exclude_args=()
divergent=0
unreserved=0

echo "Crates.io publish set (exact workspace versions absent from the index):"
while IFS=$'\t' read -r crate version; do
  [ -n "$crate" ] || continue
  check_version_level "$crate" "$version"
  rc=0
  crates_index_has_version "$crate" "$version" || rc=$?
  case "$rc" in
    0)
      printf '  %s@%s: already published, will not be republished\n' \
        "$crate" "$version"
      exclude_args+=(--exclude "$crate")

      # Advisory: a published crate whose local requirements differ from the
      # index copy has changed without a version bump. Dependents resolve
      # the index copy, so local-only edits are dead on arrival.
      published_reqs="$(crates_index_deps "$crate" "$version")" \
        || { echo "ERROR: could not read ${crate}@${version} from the index." >&2; exit 1; }
      while IFS=$'\t' read -r pkg dep req; do
        [ "$pkg" = "$crate" ] || continue
        published_req="$(awk -F'\t' -v dep="$dep" \
          '$1 == dep && $3 != "dev" { print $2; exit }' <<<"$published_reqs")"
        if [ -n "$published_req" ] \
          && [ "${published_req#^}" != "${req#^}" ]; then
          printf '      WARNING: local requirement %s = "%s" differs from the published "%s"; the index copy is what dependents resolve\n' \
            "$dep" "${req#^}" "${published_req#^}"
          divergent=1
        fi
      done <<<"$local_internal_reqs"
      ;;
    1)
      printf '  %s@%s: to publish\n' "$crate" "$version"
      publish_set+=("${crate}@${version}")

      # Trusted Publishing cannot create a crate, because the
      # configuration authorizing the release workflow lives on an existing
      # crate. Surfacing an unreserved name here puts it in the release PR,
      # rather than in a half-finished publish at T-0. The index response is
      # already cached by the query above, so this costs no extra request.
      if [ -z "$(crates_index_versions "$crate")" ]; then
        printf '      ERROR: %s has never been published; publish an initial version and add its crates.io Trusted Publishing entry (docs/release-tag-protection.md) before merging\n' \
          "$crate" >&2
        unreserved=1
      fi
      ;;
    *)
      echo "ERROR: could not query the crates.io index for ${crate}." >&2
      exit 1
      ;;
  esac
done <<<"$publishable"

if [ "$unreserved" -ne 0 ]; then
  cat >&2 <<'EOF'

ERROR: every publishable workspace crate must already exist on crates.io.

Publish an initial version of each crate named above from a trusted
maintainer machine, then configure its trusted publisher. CI cannot create
new crates through Trusted Publishing. New versions of existing crates may
remain unpublished until release; crates with publish = false are exempt.
The GitHub-only release override does not bypass this requirement.
EOF
  exit 1
fi

echo
if [ "$oversized" -ne 0 ]; then
  cat >&2 <<'EOF'
ERROR: a workspace crate skips version numbers that were never published.

The Semver checks gate compares against the newest stable release, so once
one bump covers a cycle's changes, later changes in the same cycle need no
further bump — raise the pending bump's level instead of stacking another
one (docs/changelog/guidelines.md). A publish makes the skipped numbers
permanent, so this fails before they burn.

For a deliberate skip, export ZAKURA_ALLOW_OVERSIZED_VERSION_BUMP=1 and
say why in the PR.
EOF
  if [ "$allow_oversized" = 1 ]; then
    echo >&2
    echo "WARNING: ZAKURA_ALLOW_OVERSIZED_VERSION_BUMP=1 — continuing despite oversized version bumps." >&2
  else
    exit 1
  fi
  echo
fi

if [ "${#publish_set[@]}" -eq 0 ]; then
  echo "Every publishable crate is already on the index; nothing to publish, graph check passes."
  exit 0
fi

# A dedicated target directory keeps this run's packaged archives apart
# from other checks' output and from earlier failed runs: the lockfile
# assertion below must only ever read archives this dry-run wrote.
graph_target_dir="${repo_root}/target/publish-graph-check"
rm -rf "${graph_target_dir}/package"

echo "Dry-run publishing ${#publish_set[@]} crate(s) against the live index..."
publish_status=0
CARGO_TARGET_DIR="$graph_target_dir" \
  cargo publish --workspace --dry-run --no-verify --locked \
  "${exclude_args[@]}" || publish_status=$?

echo
if [ "$publish_status" -ne 0 ]; then
  cat >&2 <<'EOF'
ERROR: the crates.io publish graph does not resolve.

Publishing the crates listed as "to publish" would leave unresolvable
crates on the index: at least one crate that stays at an already-published
version pins a requirement that cannot select any version being published
or unify with the workspace's own requirements (for example, a requirement
without a pre-release tag never matches a pre-release).
EOF
  finish_unpublishable
fi

# The dry-run resolved each packaged crate against the live index plus an
# overlay of the crates being published, and wrote the result into the
# archive as its Cargo.lock. That lock is cargo's own answer to what
# consumers of this publish will get — read it rather than re-deriving it.
# A skipped crate whose index copy pins an old major does not fail the
# dry-run: cargo resolves the old major next to the new one, and the only
# symptom is a workspace crate at a non-workspace version in a packaged
# lock. Asserting every workspace crate resolves at its workspace version
# catches duplicates, stale selections, and every pinning mistake in
# between, with no model of cargo's resolver.
echo "Publish graph resolves; checking the Cargo.lock in each packaged archive..."
if [ ! -d "${graph_target_dir}/package" ]; then
  echo "ERROR: the dry-run left no ${graph_target_dir}/package directory; adapt this check to cargo's packaging layout before trusting it." >&2
  exit 1
fi
stale=0
for entry in "${publish_set[@]}"; do
  member="${entry%@*}-${entry#*@}"
  # Locating each expected archive by name fails closed: if cargo's
  # packaging layout ever moves, this reports a missing archive instead of
  # silently checking nothing.
  archive="$(find "${graph_target_dir}/package" -name "${member}.crate" -print -quit)"
  if [ -z "$archive" ]; then
    echo "ERROR: the dry-run left no ${member}.crate under ${graph_target_dir}/package; adapt this check to cargo's packaging layout before trusting it." >&2
    exit 1
  fi
  lock="$(tar -xOzf "$archive" "${member}/Cargo.lock")" || {
    echo "ERROR: ${archive} has no readable Cargo.lock; adapt this check to cargo's packaging behavior before trusting it." >&2
    exit 1
  }
  while IFS=$'\t' read -r crate version; do
    [ -n "$crate" ] || continue
    want="${workspace_version[$crate]:-}"
    [ -n "$want" ] || continue
    if [ "$version" != "$want" ]; then
      printf 'ERROR: %s resolves %s %s; this workspace publishes %s %s.\n' \
        "$member" "$crate" "$version" "$crate" "$want" >&2
      stale=1
    fi
  done < <(awk '
    /^\[\[package\]\]/ { name = "" }
    /^name = /    { gsub(/"/, ""); name = $3 }
    /^version = / { gsub(/"/, ""); if (name != "") print name "\t" $3 }
  ' <<<"$lock")
done

if [ "$stale" -ne 0 ]; then
  cat >&2 <<'EOF'

ERROR: the crates.io publish graph resolves, but not to this workspace.

A packaged crate's Cargo.lock selects a workspace crate at a version other
than the workspace's. That happens when a crate skipped at publish time
(already published at its workspace version) pins a requirement only an
old version can satisfy: an old major does not fail resolution — cargo
selects it next to the new one, and consumers get two copies of the crate
with mismatched types between them.
EOF
  finish_unpublishable
fi

echo "Publish graph resolves at workspace versions: ${publish_set[*]}"
if [ "$divergent" = 1 ]; then
  echo "WARNING: published crates with locally diverged requirements were skipped above; review the warnings." >&2
fi
exit 0

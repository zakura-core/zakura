#!/usr/bin/env bash
# Perform the mechanical parts of preparing a release PR:
#
#   1. Bump every changed publishable crate since BASE_TAG (level chosen by
#      cargo-semver-checks: breaking -> major, anything else -> minor).
#   2. Cascade-bump every published crate that depends, directly or
#      transitively, on a crate taking a prerelease or a new major: no
#      index requirement written before this release can select such a
#      version, so a skipped dependent's index manifest would keep
#      resolving the old one — unresolvable for a prerelease, a silent
#      duplicate for a new major. They must republish with rewritten
#      requirements.
#   3. Bump the zakura package to the release tag version.
#   4. Refresh Cargo.lock.
#   5. Generate the stored config fixture for the new version (preserving historical fixtures).
#   6. Update the README install tag (stable releases only).
#   7. Validate the requested Zakura release level from the changelog.
#   8. Update ESTIMATED_RELEASE_HEIGHT from a verified release-state projection.
#   9. Require the committed release state to match the latest verified bundle.
#  10. Assemble the changelog from pending fragments.
#
# Judgment calls stay with the reviewer where they cannot be derived safely:
# minor is never downgraded to patch for library crates, new crates are
# reported but not versioned, and changelog wording still needs review. The
# "Prepare release PR" workflow supplies verified release-state inputs; local
# callers without them retain the committed-checkpoint floor.
#
# Usage:
#   ./scripts/prepare-release.sh --release-tag v1.2.3-rc0 [--base-tag v1.2.2]
#       [--estimated-release-height HEIGHT]
#       [--latest-release-state-height HEIGHT]
#       [--release-state-waiver REASON]
#       [--tag-remote URL]
#       [--no-crates] [--dry-run] [--allow-dirty-release-state] [--summary-json PATH]
#
#   --base-tag      defaults to the most recent v* tag reachable from HEAD
#   --tag-remote    canonical tag source checked before retargeting
#   --no-crates     GitHub-only release candidate: bump only the zakura package
#   --dry-run       print the bump plan and intended edits; modify nothing
#   --allow-dirty-release-state
#                   allow a pre-imported release-state update to be present
#   --summary-json  write a machine-readable summary (used for the PR body)
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_root"

# The library is linted as a standalone shellcheck input in lint.yml.
# shellcheck source=scripts/lib/crates-index.sh disable=SC1091
. "${repo_root}/scripts/lib/crates-index.sh"
# shellcheck source=scripts/lib/release-packages.sh disable=SC1091
. "${repo_root}/scripts/lib/release-packages.sh"

release_tag=""
base_tag=""
no_crates=0
dry_run=0
allow_dirty_release_state=0
summary_json=""
estimated_release_height=""
latest_release_state_height=""
release_state_waiver=""
tag_remote="https://github.com/zakura-core/zakura.git"

usage() {
  sed -n '2,42p' "$0" | sed 's/^# \{0,1\}//'
  exit "${1:-0}"
}

while [ $# -gt 0 ]; do
  case "$1" in
    --release-tag) release_tag="${2:?--release-tag needs a value}"; shift 2 ;;
    --base-tag) base_tag="${2:?--base-tag needs a value}"; shift 2 ;;
    --estimated-release-height) estimated_release_height="${2:?--estimated-release-height needs a value}"; shift 2 ;;
    --latest-release-state-height) latest_release_state_height="${2:?--latest-release-state-height needs a value}"; shift 2 ;;
    --release-state-waiver) release_state_waiver="${2:?--release-state-waiver needs a value}"; shift 2 ;;
    --tag-remote) tag_remote="${2:?--tag-remote needs a value}"; shift 2 ;;
    --no-crates) no_crates=1; shift ;;
    --dry-run) dry_run=1; shift ;;
    --allow-dirty-release-state) allow_dirty_release_state=1; shift ;;
    --summary-json) summary_json="${2:?--summary-json needs a value}"; shift 2 ;;
    -h|--help) usage ;;
    *) echo "Unknown argument: $1" >&2; usage 1 >&2 ;;
  esac
done

# --- Validation -------------------------------------------------------------

if ! [[ "$release_tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-rc[0-9]+)?$ ]]; then
  echo "ERROR: --release-tag must match vX.Y.Z or vX.Y.Z-rcN, got '${release_tag}'." >&2
  exit 1
fi

version="${release_tag#v}"
# Prerelease suffix every bumped crate inherits ("-rc0" or empty for stable).
suffix=""
case "$version" in
  *-*) suffix="-${version#*-}" ;;
esac

if [ "$no_crates" = 1 ] && [ -z "$suffix" ]; then
  echo "ERROR: --no-crates is only valid for release candidates; stable releases always version the full crate graph." >&2
  exit 1
fi
if [ -n "$release_state_waiver" ] && [ -z "$suffix" ]; then
  echo "ERROR: --release-state-waiver is only valid for urgent release candidates." >&2
  exit 1
fi

for cmd in cargo curl git jq awk perl python3; do
  command -v "$cmd" >/dev/null || { echo "Missing required tool: $cmd" >&2; exit 1; }
done
cargo release --version >/dev/null 2>&1 \
  || { echo "Missing required tool: cargo-release (cargo install cargo-release)" >&2; exit 1; }
if [ "$no_crates" = 0 ]; then
  cargo semver-checks --version >/dev/null 2>&1 \
    || { echo "Missing required tool: cargo-semver-checks (cargo install cargo-semver-checks)" >&2; exit 1; }
fi

if [ -z "$base_tag" ]; then
  if ! base_tag="$(git describe --tags --match 'v*' --abbrev=0 HEAD 2>/dev/null)"; then
    echo "ERROR: no v* release tag found; pass --base-tag explicitly." >&2
    exit 1
  fi
fi

if ! git rev-parse --verify --quiet "${base_tag}^{commit}" >/dev/null; then
  echo "ERROR: base tag '${base_tag}' does not exist or is not a commit." >&2
  exit 1
fi

if ! git merge-base --is-ancestor "$base_tag" HEAD; then
  echo "ERROR: base tag '${base_tag}' is not an ancestor of HEAD." >&2
  exit 1
fi

for height_arg in "$estimated_release_height" "$latest_release_state_height"; do
  if [ -n "$height_arg" ] && ! [[ "$height_arg" =~ ^[0-9]+$ ]] \
    || [ -n "$height_arg" ] && { [ "$height_arg" -le 0 ] || [ "$height_arg" -ge 4294967296 ]; }; then
    echo "ERROR: release-state heights must be positive u32 integers, got '${height_arg}'." >&2
    exit 1
  fi
done

if [ "$dry_run" = 0 ]; then
  dirty_tree="$(git status --porcelain --untracked-files=normal)"
  if [ -n "$dirty_tree" ]; then
    if [ "$allow_dirty_release_state" = 1 ]; then
      allow_only_release_state=1
      while IFS= read -r dirty_line; do
        [ -n "$dirty_line" ] || continue
        dirty_path="${dirty_line:3}"
        case "$dirty_path" in
          Cargo.toml|\
          Cargo.lock|\
          crates/zakura-chain/src/parameters/checkpoint/main-checkpoints.txt|\
          crates/zakura-state/src/service/finalized_state/vct/mainnet-frontier.bin|\
          crates/zakura-state/src/service/finalized_state/vct/mainnet-subtrees.bin|\
          crates/zakura-state/src/service/finalized_state/vct/mainnet-vct-manifest.json|\
          crates/zakurad/src/components/sync/end_of_support.rs)
            ;;
          *)
            allow_only_release_state=0
            break
            ;;
        esac
      done <<<"$dirty_tree"
      if [ "$allow_only_release_state" = 0 ]; then
        echo "ERROR: the working tree has changes outside the imported release-state files." >&2
        exit 1
      fi
      echo "Allowing imported release-state edits in the working tree."
    else
      echo "ERROR: the working tree is not clean; commit or stash before preparing a release." >&2
      exit 1
    fi
  fi
fi

echo "Preparing ${release_tag} from base ${base_tag}$( [ "$no_crates" = 1 ] && echo ' (zakura package only)' )"

# --- Version helpers --------------------------------------------------------

strip_pre() { printf '%s' "${1%%-*}"; }

# Set a crate's version, choosing the tool by direction. cargo-release refuses
# semver "downgrades", and attaching a prerelease suffix to an already-bumped
# stable-form version is one (2.0.0-rc1 < 2.0.0). Those versions are
# unpublished, so the change is safe: edit the manifest directly and rewrite
# workspace dependency requirements ourselves. Cargo fails closed if a
# requirement were missed — a "2.0.0" requirement does not match 2.0.0-rc1 —
# and the post-apply assertion below re-checks every target version.
set_crate_version() {
  local crate="$1" manifest_rel="$2" current="$3" target="$4"
  if [ "$(strip_pre "$current")" = "$(strip_pre "$target")" ] \
    && [ "$current" = "$(strip_pre "$current")" ]; then
    echo "(direct manifest edit: cargo-release treats ${current} -> ${target} as a downgrade)"
    OLD="$current" NEW="$target" perl -pi -e \
      's/^version = "\Q$ENV{OLD}\E"$/version = "$ENV{NEW}"/ && $done++ unless $done' \
      "$manifest_rel"
    local dep_manifest
    while IFS= read -r dep_manifest; do
      rewrite_prerelease_dependency_requirements "$dep_manifest" "$crate" "$target"
    done < <(jq -r '.packages[].manifest_path' <<<"$metadata")
  else
    cargo release version "$target" \
      --verbose --execute --no-confirm --allow-branch '*' -p "$crate"
  fi
}

bump_level() {
  # bump_level X.Y.Z major|minor
  local core="$1" level="$2" x y
  x="${core%%.*}"
  y="${core#*.}"; y="${y%%.*}"
  case "$level" in
    major) printf '%d.0.0' "$((x + 1))" ;;
    minor) printf '%d.%d.0' "$x" "$((y + 1))" ;;
    *) echo "internal error: unknown bump level '$level'" >&2; return 1 ;;
  esac
}

bump_patch() {
  # bump_patch X.Y.Z
  local core="$1" x y z
  x="${core%%.*}"
  y="${core#*.}"; y="${y%%.*}"
  z="${core##*.}"
  printf '%d.%d.%d' "$x" "$y" "$((z + 1))"
}

semver_class() {
  # semver_class X.Y.Z[-PRE]
  # The semver-compatible class of a version: the prefix a caret
  # requirement holds fixed, up to the leftmost non-zero component.
  # 4.1.3 -> 4, 0.3.2 -> 0.3, 0.0.7 -> 0.0.7. The prerelease tag is
  # dropped: it orders versions inside a class, not classes.
  local core x y z
  core="$(strip_pre "$1")"
  x="${core%%.*}"
  y="${core#*.}"; y="${y%%.*}"
  z="${core##*.}"
  if [ "$x" != 0 ]; then
    printf '%s' "$x"
  elif [ "$y" != 0 ]; then
    printf '%s.%s' "$x" "$y"
  else
    printf '%s.%s.%s' "$x" "$y" "$z"
  fi
}

manifest_rewrite_dev_only() {
  # Whether every changed line in the manifest's uncommitted diff lies in a
  # dev-dependencies table. Deletion-only hunks cannot be attributed to a
  # section of the new file and count as non-dev (conservative).
  local manifest_rel="$1" lines
  lines="$(git diff -U0 -- "$manifest_rel" | awk '
    /^@@/ {
      plus = $3; sub(/^\+/, "", plus)
      n = split(plus, p, ",")
      start = p[1]; count = (n > 1 ? p[2] : 1)
      if (count == 0) { print "DELETION"; next }
      for (i = 0; i < count; i++) print start + i
    }
  ')"
  [ -n "$lines" ] || return 0
  if grep -q '^DELETION$' <<<"$lines"; then
    return 1
  fi
  awk -v list="$lines" '
    BEGIN { n = split(list, a, "\n"); for (i = 1; i <= n; i++) changed[a[i]] = 1 }
    /^\[/ { section = $0 }
    (FNR in changed) && section !~ /dev-dependencies/ { bad = 1; exit }
    END { exit bad }
  ' "$manifest_rel"
}

# --- Phase A: analyse changed publishable crates ----------------------------
#
# Analysis is fully separated from mutation so --dry-run is exact and
# cargo-semver-checks always sees unmodified manifests.

crates_json='[]'
plan_names=()
plan_targets=()
plan_currents=()
plan_manifests=()
# Crates with a plan or report entry, and the version each publish-set
# member will carry — inputs to the cascade closure below.
declare -A has_row=()
declare -A publish_target=()

metadata="$(cargo metadata --format-version 1 --no-deps)"
zakura_old="$(
  jq -r '.packages[] | select(.name == "zakura") | .version' <<<"$metadata"
)"

# Match base-tag packages by Cargo package name rather than their current
# manifest path. Repository-only moves must not make existing published crates
# look new to the release planner.
declare -A base_manifest_by_crate=()
declare -A base_version_by_crate=()
while IFS=$'\t' read -r base_crate base_version base_manifest_rel; do
  [ -n "$base_crate" ] || continue
  if [ -n "${base_manifest_by_crate[$base_crate]:-}" ]; then
    echo "ERROR: duplicate package '${base_crate}' at ${base_tag}." >&2
    exit 1
  fi
  base_manifest_by_crate["$base_crate"]="$base_manifest_rel"
  base_version_by_crate["$base_crate"]="$base_version"
done < <(list_release_packages_at "$base_tag")

base_zakura_version="$(
  # Transition fallback: tags created before the crates/ move keep
  # zakurad/Cargo.toml at the repo root; remove once a post-move tag exists.
  { git show "${base_tag}:crates/zakurad/Cargo.toml" 2>/dev/null \
    || git show "${base_tag}:zakurad/Cargo.toml"; } \
    | awk -F ' *= *' '$1 == "version" { gsub(/"/, "", $2); print $2; exit }'
)"
if [ -z "$base_zakura_version" ]; then
  echo "ERROR: could not read the zakura package version at ${base_tag}." >&2
  exit 1
fi
version_readiness="$(
  python3 scripts/release-readiness.py version \
    --repo-root "$repo_root" \
    --base-version "$base_zakura_version" \
    --release-tag "$release_tag"
)"
echo "Zakura release level: $(jq -r \
  '"target \(.target), minimum \(.minimum_version) (\(.minimum_level)); categories: \(.categories | join(", "))"' \
  <<<"$version_readiness")"

retarget_unpublished=0
latest_changelog_version="$(jq -r '.changelog.latest_version' <<<"$version_readiness")"
pending_fragments="$(jq -r '.changelog.pending_fragments' <<<"$version_readiness")"
unreleased_category_count="$(
  jq -r '.changelog.unreleased_categories | length' <<<"$version_readiness"
)"
old_tag_ref="refs/tags/v${zakura_old}"
# Only reuse an unpublished release section. A tagged release keeps its
# entries even when there are no new changelog entries for this candidate.
if [ -n "$suffix" ] \
  && [ "$zakura_old" != "$version" ] \
  && [ "$latest_changelog_version" = "$zakura_old" ] \
  && [ "$pending_fragments" -eq 0 ] \
  && [ "$unreleased_category_count" -eq 0 ] \
  && ! git show-ref --verify --quiet "$old_tag_ref"; then
  if [ "$(git rev-parse --is-shallow-repository)" != "false" ]; then
    echo "ERROR: cannot retarget an unpublished release from a shallow repository." >&2
    exit 1
  fi
  remote_tag_status=0
  git ls-remote --exit-code --refs "$tag_remote" "$old_tag_ref" >/dev/null 2>&1 \
    || remote_tag_status=$?
  case "$remote_tag_status" in
    0) ;; # The canonical remote already has the previous release tag.
    2)
      retarget_unpublished=1
      echo "Retargeting unpublished release preparation v${zakura_old} to ${release_tag}."
      ;;
    *)
      echo "ERROR: could not verify ${old_tag_ref} against ${tag_remote}." >&2
      exit 1
      ;;
  esac
fi

add_to_plan() {
  # add_to_plan name target current manifest_rel
  plan_names+=("$1")
  plan_targets+=("$2")
  plan_currents+=("$3")
  plan_manifests+=("$4")
  publish_target["$1"]="$2"
}

add_crate_row() {
  # add_crate_row name base current target level reason
  has_row["$1"]=1
  crates_json="$(jq \
    --arg name "$1" --arg base "$2" --arg current "$3" \
    --arg target "$4" --arg level "$5" --arg reason "$6" \
    '. + [{name: $name, base: $base, current: $current,
           target: $target, level: $level, reason: $reason}]' \
    <<<"$crates_json")"
}

if [ "$no_crates" = 0 ]; then
  while IFS=$'\t' read -r crate manifest_path current_version; do
    [ -n "$crate" ] || continue
    # The zakura package itself is versioned from the release tag below.
    [ "$crate" != "zakura" ] || continue

    manifest_rel="${manifest_path#"$repo_root"/}"
    crate_dir="$(dirname "$manifest_rel")"
    base_manifest_rel="${base_manifest_by_crate[$crate]:-}"

    if [ -z "$base_manifest_rel" ]; then
      if ! git diff --quiet "$base_tag" -- "$crate_dir"; then
        echo "NOTICE: ${crate} is new since ${base_tag}; choose its initial publish version manually." >&2
        add_crate_row "$crate" "" "$current_version" "" "manual" \
          "new crate since ${base_tag}; choose the initial version manually"
      fi
      continue
    fi

    # Assumes [package] has a literal version before any other version key;
    # manifests using version.workspace = true would need different parsing.
    base_version="${base_version_by_crate[$crate]:-}"
    if [ -z "$base_version" ]; then
      echo "ERROR: could not read ${crate}'s package version at ${base_tag}." >&2
      exit 1
    fi

    base_crate_dir="$(dirname "$base_manifest_rel")"
    if git diff --quiet "$base_tag" -- "$base_crate_dir" "$crate_dir"; then
      # Stable promotion must de-rc the entire publishable workspace, not only
      # crates changed since the final release candidate.
      if [ -z "$suffix" ] && [ "$current_version" != "$(strip_pre "$current_version")" ]; then
        target="$(strip_pre "$current_version")"
        add_crate_row "$crate" "$base_version" "$current_version" "$target" \
          "kept" "unchanged since ${base_tag}; prerelease suffix removed for stable release"
        add_to_plan "$crate" "$target" "$current_version" "$manifest_rel"
      fi
      continue
    fi

    if [ "$retarget_unpublished" = 1 ] \
      && [ "$current_version" = "$base_version" ]; then
      add_crate_row "$crate" "$base_version" "$current_version" "$current_version" \
        "kept" "unchanged in the existing unpublished release preparation"
      continue
    fi

    if [ "$current_version" != "$base_version" ]; then
      # Already bumped on main (e.g. by the semver-checks merge gate): keep
      # the chosen level and only align the prerelease suffix. This handles
      # rc -> rc and rc -> stable uniformly.
      target="$(strip_pre "$current_version")${suffix}"
      if [ "$target" = "$current_version" ]; then
        add_crate_row "$crate" "$base_version" "$current_version" "$current_version" \
          "kept" "already bumped on main; suffix already matches"
      else
        add_crate_row "$crate" "$base_version" "$current_version" "$target" \
          "kept" "already bumped on main; prerelease suffix aligned"
        add_to_plan "$crate" "$target" "$current_version" "$manifest_rel"
      fi
      continue
    fi

    # Changed but unbumped: let cargo-semver-checks pick the level against the
    # exact base version. Published baselines can reuse the rustdoc JSON warmed
    # by semver-checks.yml; unpublished base versions fall back to the git tag.
    baseline_args=(--baseline-rev "$base_tag")
    baseline_description="$base_tag (git)"
    index_rc=0
    crates_index_has_version "$crate" "$base_version" || index_rc=$?
    case "$index_rc" in
      0)
        baseline_args=(--baseline-version "$base_version")
        baseline_description="${crate}@${base_version} (crates.io)"
        ;;
      1) ;;
      *)
        echo "ERROR: could not query the crates.io index for ${crate}." >&2
        exit 1
        ;;
    esac
    echo "Running cargo-semver-checks for ${crate} against ${baseline_description}..."
    semver_output=""
    semver_status=0
    semver_output="$(
      cargo semver-checks --package "$crate" --default-features \
        "${baseline_args[@]}" 2>&1
    )" || semver_status=$?

    if [ "$semver_status" -eq 0 ]; then
      level="minor"
      reason="semver-checks clean; crate changed, minor is the conservative floor"
    elif grep -qi 'requires new major version' <<<"$semver_output"; then
      level="major"
      reason="semver-checks detected a breaking change"
    elif grep -qi 'requires new minor version' <<<"$semver_output"; then
      level="minor"
      reason="semver-checks requires a minor bump"
    else
      echo "ERROR: cargo-semver-checks failed for ${crate} without a bump verdict:" >&2
      echo "$semver_output" >&2
      exit 1
    fi

    base_core="$(strip_pre "$base_version")"
    if [ "$level" = "major" ]; then
      target_core="$(bump_level "$base_core" major)"
    elif [ "$base_version" != "$base_core" ]; then
      # The base version is an unpublished prerelease: compatible changes fold
      # into the pending bump instead of stacking another one.
      target_core="$base_core"
    else
      target_core="$(bump_level "$base_core" minor)"
    fi
    target="${target_core}${suffix}"

    if [ "$target" = "$current_version" ]; then
      add_crate_row "$crate" "$base_version" "$current_version" "$current_version" \
        "$level" "${reason}; version already at target"
      continue
    fi

    add_crate_row "$crate" "$base_version" "$current_version" "$target" "$level" "$reason"
    add_to_plan "$crate" "$target" "$current_version" "$manifest_rel"
  done < <(
    jq -r '
      .packages[]
      | select(.publish == null or (.publish | length) > 0)
      | [.name, .manifest_path, .version]
      | @tsv
    ' <<<"$metadata"
  )

  # --- Cascade: republish the dependents of prereleases and new majors ------
  #
  # A published crate is skipped at publish time, so its dependents resolve
  # the manifest on the index — not the local one. When a crate being
  # published takes a version no index requirement written before this
  # release can select — any prerelease (a requirement without a
  # pre-release tag never matches one), or a version opening a new
  # semver-compatible class (which does not fail resolution: cargo selects
  # the old major next to the new one, duplicating the crate in consumers'
  # graphs) — skipping its dependents stops being an option. That is how
  # v1.1.0-rc0 became unpublishable: index zakura-node-services 3.0.0 pins
  # zakura-chain ^3.0.0, which can never select the prerelease 3.1.0-rc0.
  # Fold the crate's whole dependent closure into the plan with patch
  # bumps: plain dependency-graph reachability, no model of cargo's
  # resolver. check-crate-publish-graph.sh gates the outcome by asserting
  # on the Cargo.lock cargo writes into every packaged archive.

  # Seed the publish set with crates already at unpublished versions (for
  # example bumps prepared for an earlier release candidate that never
  # published crates): they publish as-is, and cascades must see them.
  while IFS=$'\t' read -r crate current_version; do
    [ -n "$crate" ] || continue
    [ "$crate" != "zakura" ] || continue
    [ -n "${publish_target[$crate]:-}" ] && continue
    index_rc=0
    crates_index_has_version "$crate" "$current_version" || index_rc=$?
    case "$index_rc" in
      0) ;;
      1) publish_target["$crate"]="$current_version" ;;
      *) echo "ERROR: could not query the crates.io index for ${crate}." >&2; exit 1 ;;
    esac
  done < <(
    jq -r '
      .packages[]
      | select(.publish == null or (.publish | length) > 0)
      | [.name, .version]
      | @tsv
    ' <<<"$metadata"
  )

  # Workspace dependency edges (dependent -> dependency), dev excluded:
  # published dev requirements are never used by dependents.
  internal_edges="$(jq -r '
    .packages[]
    | .name as $pkg
    | .dependencies[]
    | select(.path != null and .kind != "dev")
    | [$pkg, .name]
    | @tsv
  ' <<<"$metadata")"

  # Why each crate must republish, keyed by crate name; doubles as the
  # visited set for the closure walk. Seeded with the triggers — publish-set
  # members taking a version no index requirement on them can select.
  declare -A cascade_why=()
  cascade_queue=()
  while IFS=$'\t' read -r crate _; do
    [ -n "$crate" ] || continue
    target="${publish_target[$crate]:-}"
    [ -n "$target" ] || continue
    published_versions="$(crates_index_versions "$crate")" || {
      echo "ERROR: could not query the crates.io index for ${crate}." >&2
      exit 1
    }
    # A crate that has never been published cannot be pinned by any index
    # manifest, whatever version it starts at.
    [ -n "$published_versions" ] || continue
    if [ "$target" != "$(strip_pre "$target")" ]; then
      cascade_why["$crate"]="takes the prerelease ${target}"
    else
      target_class="$(semver_class "$target")"
      class_published=0
      while IFS= read -r published_version; do
        [ -n "$published_version" ] || continue
        if [ "$(semver_class "$published_version")" = "$target_class" ]; then
          class_published=1
          break
        fi
      done <<<"$published_versions"
      [ "$class_published" = 0 ] || continue
      cascade_why["$crate"]="takes the new major ${target}"
    fi
    cascade_queue+=("$crate")
  done < <(
    jq -r '
      .packages[]
      | select(.publish == null or (.publish | length) > 0)
      | [.name, .version]
      | @tsv
    ' <<<"$metadata"
  )

  # Grow the transitive dependent closure: any dependent of a crate that
  # must move must itself move, or its own index copy keeps pinning the
  # old version. Breadth-first over reverse dependency edges.
  queue_head=0
  while [ "$queue_head" -lt "${#cascade_queue[@]}" ]; do
    moved="${cascade_queue[$queue_head]}"
    queue_head=$((queue_head + 1))
    while IFS=$'\t' read -r pkg dep; do
      [ "$dep" = "$moved" ] || continue
      # The zakura package is versioned from the release tag and always
      # publishes alongside crate releases.
      [ "$pkg" != "zakura" ] || continue
      [ -z "${cascade_why[$pkg]:-}" ] || continue
      case "${cascade_why[$moved]}" in
        takes*) cascade_why["$pkg"]="depends on ${moved}, which ${cascade_why[$moved]}" ;;
        *) cascade_why["$pkg"]="depends on ${moved}, which republishes in this cascade" ;;
      esac
      cascade_queue+=("$pkg")
    done <<<"$internal_edges"
  done

  while IFS=$'\t' read -r crate manifest_path current_version; do
    [ -n "$crate" ] || continue
    [ "$crate" != "zakura" ] || continue
    [ -n "${cascade_why[$crate]:-}" ] || continue
    [ -z "${has_row[$crate]:-}" ] || continue
    manifest_rel="${manifest_path#"$repo_root"/}"

    index_rc=0
    crates_index_has_version "$crate" "$current_version" || index_rc=$?
    case "$index_rc" in
      0) ;;
      1) continue ;; # unpublished: already in the publish set, ships as-is
      *) echo "ERROR: could not query the crates.io index for ${crate}." >&2; exit 1 ;;
    esac

    # Choose the next patch version whose stable form and suffixed form
    # are both free on the index, so the later stable fold cannot collide
    # with a version published from another line (such as a hotfix).
    published_versions="$(crates_index_versions "$crate")" || {
      echo "ERROR: could not query the crates.io index for ${crate}." >&2
      exit 1
    }
    core="$(strip_pre "$current_version")"
    [ "$current_version" != "$core" ] || core="$(bump_patch "$core")"
    while grep -Fxq -- "$core" <<<"$published_versions" \
      || grep -Fxq -- "${core}${suffix}" <<<"$published_versions"; do
      core="$(bump_patch "$core")"
    done
    target="${core}${suffix}"

    add_crate_row "$crate" "$current_version" "$current_version" "$target" \
      "cascade" \
      "${cascade_why[$crate]}; a skipped crate's index manifest would keep resolving the old version"
    add_to_plan "$crate" "$target" "$current_version" "$manifest_rel"
  done < <(
    jq -r '
      .packages[]
      | select(.publish == null or (.publish | length) > 0)
      | [.name, .manifest_path, .version]
      | @tsv
    ' <<<"$metadata"
  )
fi

# The workflow projects the release height from a digest-verified
# release-state bundle. Local callers retain the committed checkpoint plus
# three days of blocks at target spacing as a fail-safe floor.
eos_file="crates/zakurad/src/components/sync/end_of_support.rs"
checkpoint_file="crates/zakura-chain/src/parameters/checkpoint/main-checkpoints.txt"
committed_height="$(tail -1 "$checkpoint_file" | cut -d' ' -f1)"
eos_floor="$(python3 scripts/release-readiness.py eos-floor --height "$committed_height")"
if [ -n "$latest_release_state_height" ] \
  && [ "$latest_release_state_height" -gt "$committed_height" ] \
  && [ -z "$release_state_waiver" ]; then
  cat >&2 <<EOF
ERROR: committed Mainnet release state ends at ${committed_height}, but the
latest verified bundle ends at ${latest_release_state_height}.

Run the Update Mainnet release state workflow, review and merge its PR, then
retry release preparation. For an urgent release candidate only, pass a
non-empty --release-state-waiver reason so the exception is recorded.
EOF
  exit 1
fi
eos_old="$(
  grep -oE 'ESTIMATED_RELEASE_HEIGHT: u32 = [0-9_]+' "$eos_file" \
    | grep -oE '[0-9_]+$' | tr -d '_'
)"
eos_target="$eos_floor"
eos_basis="committed checkpoint ${committed_height} + three days of blocks"
if [ -n "$estimated_release_height" ] \
  && [ "$estimated_release_height" -gt "$eos_target" ]; then
  eos_target="$estimated_release_height"
  eos_basis="verified release-state projection"
fi
eos_floored=0
[ "$eos_old" -lt "$eos_target" ] && eos_floored=1

fragment_count="$(find docs/changelog/unreleased -name '*.md' ! -name 'README.md' | wc -l | tr -d ' ')"

# --- Report the plan --------------------------------------------------------

echo
echo "Bump plan:"
jq -r '.[] | "  \(.name): \(.base // "-") -> \(.target // "?") [\(.level)] (\(.reason))"' \
  <<<"$crates_json"
[ "$(jq 'length' <<<"$crates_json")" != 0 ] || echo "  (no publishable crate changes)"
echo "  zakura: ${zakura_old} -> ${version} (release tag)"
if [ "$eos_floored" = 1 ]; then
  echo "  ESTIMATED_RELEASE_HEIGHT: ${eos_old} -> ${eos_target} (${eos_basis})"
else
  echo "  ESTIMATED_RELEASE_HEIGHT: ${eos_old} already at or above ${eos_target} (${eos_basis})"
fi
if [ -n "$latest_release_state_height" ]; then
  echo "  Release state: committed ${committed_height}, latest verified ${latest_release_state_height}"
fi
if [ -n "$release_state_waiver" ]; then
  echo "  Release-state waiver: ${release_state_waiver}"
fi
echo "  Changelog fragments to consume: ${fragment_count}"
if [ -z "$suffix" ]; then
  echo "  README install tag -> ${release_tag}"
else
  echo "  README install tag: unchanged (release candidate)"
fi

write_summary() {
  [ -n "$summary_json" ] || return 0
  jq -n \
    --arg release_tag "$release_tag" \
    --arg base_tag "$base_tag" \
    --argjson no_crates "$([ "$no_crates" = 1 ] && echo true || echo false)" \
    --argjson dry_run "$([ "$dry_run" = 1 ] && echo true || echo false)" \
    --argjson crates "$crates_json" \
    --argjson version_readiness "$version_readiness" \
    --arg zakura_old "$zakura_old" \
    --arg zakura_new "$version" \
    --argjson eos_old "$eos_old" \
    --argjson eos_target "$eos_target" \
    --arg eos_basis "$eos_basis" \
    --argjson eos_floored "$([ "$eos_floored" = 1 ] && echo true || echo false)" \
    --argjson committed_release_state_height "$committed_height" \
    --argjson latest_release_state_height "${latest_release_state_height:-$committed_height}" \
    --arg release_state_waiver "$release_state_waiver" \
    --argjson retargeted_unpublished "$([ "$retarget_unpublished" = 1 ] && echo true || echo false)" \
    --argjson readme_updated "$([ -z "$suffix" ] && echo true || echo false)" \
    --argjson fragments_consumed "$fragment_count" \
    '{release_tag: $release_tag, base_tag: $base_tag, no_crates: $no_crates,
      dry_run: $dry_run, crates: $crates,
      version_readiness: $version_readiness,
      retargeted_unpublished: $retargeted_unpublished,
      zakura: {old: $zakura_old, new: $zakura_new},
      eos: {old: $eos_old, target: $eos_target, basis: $eos_basis,
            floored: $eos_floored},
      release_state: {
        committed_height: $committed_release_state_height,
        latest_verified_height: $latest_release_state_height,
        waiver: $release_state_waiver
      },
      fixture: ("crates/zakurad/tests/common/configs/v" + $zakura_new + ".toml"),
      readme_updated: $readme_updated,
      fragments_consumed: $fragments_consumed}' \
    > "$summary_json"
  echo "Wrote summary to ${summary_json}"
}

if [ "$dry_run" = 1 ]; then
  echo
  echo "Dry run: no files were modified."
  write_summary
  exit 0
fi

# --- Phase B: apply ---------------------------------------------------------

# --allow-branch '*' because CI runs on a detached HEAD (and local prep may
# run on a scratch branch); the workspace's dependent-version = "fix" release
# setting rewrites
# workspace-internal requirements alongside each cargo-release bump.
if [ "${#plan_names[@]}" -gt 0 ]; then
  for i in "${!plan_names[@]}"; do
    echo
    echo "==> Bumping ${plan_names[$i]} to ${plan_targets[$i]}"
    set_crate_version "${plan_names[$i]}" "${plan_manifests[$i]}" \
      "${plan_currents[$i]}" "${plan_targets[$i]}"
  done
fi

# The zakura bump must precede the changelog step: prepare-release-changelog
# asserts the tag matches the zakura package version.
if [ "$zakura_old" != "$version" ]; then
  echo
  echo "==> Bumping zakura to ${version}"
  set_crate_version zakura crates/zakurad/Cargo.toml "$zakura_old" "$version"
else
  echo "zakura package is already at ${version}."
fi

# Every planned version must have landed exactly; a missed manifest edit
# would otherwise surface much later (or not at all for a kept requirement).
echo
echo "==> Checking applied versions"
applied="$(cargo metadata --format-version 1 --no-deps)"
assert_version() {
  local crate="$1" want="$2" got
  got="$(jq -r --arg name "$crate" \
    '.packages[] | select(.name == $name) | .version' <<<"$applied")"
  if [ "$got" != "$want" ]; then
    echo "ERROR: ${crate} is at ${got} after the bump, expected ${want}." >&2
    exit 1
  fi
}
if [ "${#plan_names[@]}" -gt 0 ]; then
  for i in "${!plan_names[@]}"; do
    assert_version "${plan_names[$i]}" "${plan_targets[$i]}"
  done
fi
assert_version zakura "$version"
echo "All applied versions match the plan."

# cargo-release's dependent-version = "fix" deliberately keeps compatible
# requirements. A prerelease requirement is compatible with the corresponding
# stable version, so stable promotion must normalize internal path requirements
# explicitly after every package has reached its final workspace version.
if [ -z "$suffix" ]; then
  echo
  echo "==> Normalizing internal prerelease requirements"
  while IFS=$'\t' read -r manifest_path dependency_key dependency_version; do
    [ -n "$manifest_path" ] || continue
    DEPENDENCY="$dependency_key" NEW="$dependency_version" perl -0777 -pi -e '
      s~
        (\Q$ENV{DEPENDENCY}\E\s*=\s*\{[^}]*?\bversion\s*=\s*")
        [^"]*-[^"]*
        (")
      ~$1$ENV{NEW}$2~gx
    ' "$manifest_path"
  done < <(
    jq -r '
      ([.packages[] | {key: .name, value: .version}] | from_entries) as $versions
      | .packages[]
      | .manifest_path as $manifest
      | .dependencies[]
      | select(.path != null and (.req | test("-")))
      | [$manifest, (.rename // .name), $versions[.name]]
      | @tsv
    ' <<<"$applied" | sort -u
  )
  echo "Internal prerelease requirements now use final workspace versions."
fi

# Requirement rewrites (the workspace's dependent-version = "fix") must stay
# inside the bump plan: a published crate whose manifest is rewritten but
# not republished leaves the published graph unresolvable, because
# dependents resolve the unmodified index copy. The cascade planning above
# should make this unreachable; fail closed if cargo-release rewrote
# something the plan missed.
echo
echo "==> Checking that requirement rewrites stayed inside the bump plan"
declare -A in_plan=()
for planned_name in "${plan_names[@]}"; do in_plan["$planned_name"]=1; done
in_plan[zakura]=1
unplanned_rewrite=0
while IFS= read -r manifest_rel; do
  [ -n "$manifest_rel" ] || continue
  crate="$(jq -r --arg m "${repo_root}/${manifest_rel}" '
    .packages[]
    | select(.manifest_path == $m)
    | select(.publish == null or (.publish | length) > 0)
    | .name
  ' <<<"$metadata")"
  [ -n "$crate" ] || continue
  [ -z "${in_plan[$crate]:-}" ] || continue

  crate_version="$(jq -r --arg name "$crate" \
    '.packages[] | select(.name == $name) | .version' <<<"$metadata")"
  index_rc=0
  crates_index_has_version "$crate" "$crate_version" || index_rc=$?
  if [ "$index_rc" = 1 ]; then
    echo "NOTICE: ${manifest_rel} was rewritten; ${crate}@${crate_version} is not on the index yet, so the rewrite ships when it publishes."
    continue
  fi
  if [ "$index_rc" != 0 ]; then
    echo "ERROR: could not query the crates.io index for ${crate}." >&2
    exit 1
  fi

  if manifest_rewrite_dev_only "$manifest_rel"; then
    echo "NOTICE: ${manifest_rel} rewrite is confined to dev-dependencies; dependents never see published dev requirements, so ${crate} is not republished."
    continue
  fi

  echo "ERROR: ${manifest_rel} was rewritten outside dev-dependencies, but ${crate}@${crate_version} is published and not in the bump plan." >&2
  echo "       Dependents resolve the index copy of a skipped crate, so this rewrite cannot ship and the published graph would not resolve. The cascade planner missed it — report this, and bump ${crate} into the plan manually." >&2
  unplanned_rewrite=1
done < <(git diff --name-only -- '*Cargo.toml')
if [ "$unplanned_rewrite" = 1 ]; then
  exit 1
fi
echo "No requirement rewrites outside the bump plan."

echo
echo "==> Refreshing Cargo.lock"
cargo update --workspace
cargo metadata --format-version 1 --locked >/dev/null

# Generate the stored config fixture for the new version after the bump so the
# binary self-reports the new version. Released historical v*.toml fixtures are
# preserved forever because they form the compatibility corpus and default
# catalog; an unpublished pre-tag version's fixture is removed when moving to a
# new version. The default cache and identity paths are read back from the
# generated config (scoped to [state] and [network], since paths are platform
# dependent: XDG on Linux, ~/Library/Caches on macOS) and replaced globally,
# matching the acceptance test's normalization — the cache path also appears in
# other fields such as cookie_dir.
echo
echo "==> Generating the stored config fixture"
if [ "$zakura_old" != "$version" ] \
  && ! git rev-parse --verify --quiet "refs/tags/v${zakura_old}" >/dev/null; then
  rm -f "crates/zakurad/tests/common/configs/v${zakura_old}.toml"
fi
cargo build --bin zakurad
generated="$(./target/debug/zakurad generate)"
default_cache_dir="$(printf '%s\n' "$generated" | awk -F'"' '
  /^\[/ { section = $0; next }
  section == "[state]" && /^(# )?cache_dir = "/ { print $2; exit }
')"
default_identity_dir="$(printf '%s\n' "$generated" | awk -F'"' '
  /^\[/ { section = $0; next }
  section == "[network]" && /^(# )?identity_dir = "/ { print $2; exit }
')"
if [ -z "$default_cache_dir" ] || [ -z "$default_identity_dir" ]; then
  echo "ERROR: could not read default cache/identity paths from 'zakurad generate' output." >&2
  exit 1
fi
printf '%s\n' "$generated" \
  | sed "s#${default_cache_dir}#cache_dir#g" \
  | sed "s#${default_identity_dir}#identity_dir#g" \
  > "crates/zakurad/tests/common/configs/v${version}.toml"

if [ -z "$suffix" ]; then
  # Stable releases move the README source-install example to the new tag via
  # the committed pre-release-replacements rule in crates/zakurad/Cargo.toml
  # (cargo release version deliberately skips the replace step).
  echo
  echo "==> Updating the README install tag"
  cargo release replace --verbose --execute --no-confirm --allow-branch '*' -p zakura
fi

if [ "$eos_floored" = 1 ]; then
  echo
  echo "==> Updating ESTIMATED_RELEASE_HEIGHT to ${eos_target}"
  formatted="$(echo "$eos_target" | awk '{n=$0; r=""; for(i=length(n);i>0;i--) { r=substr(n,i,1) r; if((length(n)-i)%3==2 && i>1) r="_" r }; print r}')"
  # sed -i needs a suffix argument on macOS; keep the script runnable locally.
  sed -i.prepare-release.bak \
    "s/ESTIMATED_RELEASE_HEIGHT: u32 = [0-9_]*/ESTIMATED_RELEASE_HEIGHT: u32 = ${formatted}/" \
    "$eos_file"
  rm -f "${eos_file}.prepare-release.bak"
fi

echo
echo "==> Assembling the changelog"
make prepare-release-changelog \
  RELEASE_TAG="$release_tag" \
  RETARGET_UNPUBLISHED="$retarget_unpublished" \
  TAG_REMOTE="$tag_remote"

echo
echo "Release preparation for ${release_tag} is complete; review with 'git diff'."
write_summary

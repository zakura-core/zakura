#!/usr/bin/env bash
# Exercise the release script without contacting a registry or sleeping.
set -euo pipefail
cd "$(dirname "$0")/../.."
sandbox="$(mktemp -d)"
trap 'rm -rf "$sandbox"' EXIT
export TMPDIR="$sandbox" PATH="$sandbox:$PATH"
export CARGO_REGISTRY_TOKEN=unused
cat > "$sandbox/curl" <<'STUB'
#!/usr/bin/env bash
set -eu
while [ "$1" != -o ]; do shift; done
file="$2"
version=1
case "${!#}" in
  */base) version=2 ;;
  */library) if [ -e "$TMPDIR/visible" ]; then version=2; fi ;;
  */app) if [ "$scenario" = complete ] && [ -e "$TMPDIR/visible" ]; then version=2; fi ;;
esac
echo "{\"vers\":\"$version.0.0\"}" > "$file"
printf 200
STUB
cat > "$sandbox/sleep" <<'STUB'
#!/usr/bin/env bash
set -eu
echo "$1" >> "$TMPDIR/delays"
if [ "$1" != 30 ] || [ "$scenario" != slow ]; then touch "$TMPDIR/visible"; fi
STUB
cat > "$sandbox/cargo" <<'STUB'
#!/usr/bin/env bash
set -eu
if [ "$1" = metadata ]; then
  echo '{"packages":[{"name":"base","version":"2.0.0"},{"name":"library","version":"2.0.0"},{"name":"app","version":"2.0.0"}]}'
  exit 0
fi
echo "$*" >> "$TMPDIR/calls"
case "$scenario" in
  permanent)
    echo 'warning: failed to get successful HTTP response from registry, got 503'
    echo 'error: invalid authentication token' ;;
  outage) echo 'error: failed to get successful HTTP response from registry, got 503' ;;
  *)
    if [ -e "$TMPDIR/visible" ]; then exit 0; fi
    echo '    Uploaded library v2.0.0 to registry `crates-io`'
    echo 'error: unable to publish app v2.0.0 due to a timeout while waiting for published dependencies to be available.' ;;
esac
exit 101
STUB
chmod +x "$sandbox"/{cargo,curl,sleep}

check_publish() {
  export scenario="$1"
  local expected_status="$2" expected_delays="$3" expected_calls="$4" result=0
  rm -f "$sandbox/visible"
  : > "$sandbox/delays"
  : > "$sandbox/calls"
  bash scripts/publish-crates.sh publish --output "$sandbox/plan" || result=$?
  if [ "$result" != "$expected_status" ] ||
     [ "$(paste -sd, "$sandbox/delays")" != "$expected_delays" ] ||
     [ "$(grep -c -- '--exclude base' "$sandbox/calls")" != "$expected_calls" ]; then
    echo "$scenario failed with status $result. Delays and calls:" >&2
    cat "$sandbox/delays" "$sandbox/calls" >&2
    exit 1
  fi
  jq -e '.counts.to_publish == 2 and .counts.already_published == 1' "$sandbox/plan" >/dev/null
}

check_publish slow 0 30,60 2
tail -1 "$sandbox/calls" | grep -F -- '--exclude base --exclude library'
check_publish complete 0 30 1
check_publish permanent 101 '' 1
check_publish outage 101 30,60,120 4

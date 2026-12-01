#!/usr/bin/env bash

set -euo pipefail

test_dir=$(mktemp -d)
cleanup() {
  rm -rf "$test_dir"
}
trap cleanup EXIT

export APT_BUDGET_SECONDS=120
export APT_ATTEMPT_SECONDS=5
export APT_MIRRORS_FILE="$test_dir/apt-mirrors.txt"
export APT_CACHE_DIR="$test_dir/packages"

printf '%s\t%s\n' \
  'http://azure.archive.ubuntu.com/ubuntu/' 'priority:1' \
  'https://archive.ubuntu.com/ubuntu/' 'priority:2' \
  > "$APT_MIRRORS_FILE"

# shellcheck source=.github/actions/setup-zakura-build/install-ubuntu-packages.sh
source "$(dirname "$0")/install-ubuntu-packages.sh"

attempts=0
declare -a attempt_limits=()

sudo() {
  "$@"
}

# The sudo test double dispatches this function in the current shell.
# shellcheck disable=SC2032
timeout() {
  if [[ "$1" != "--kill-after=30" ]]; then
    echo "unexpected timeout option: $1" >&2
    return 1
  fi
  shift
  attempt_limits+=("$1")
  shift
  "$@"
}

sleep() {
  :
}

fake_apt() {
  attempts=$((attempts + 1))
  if (( attempts == 1 )); then
    return 124
  fi
}

apt_deadline=$((SECONDS + APT_BUDGET_SECONDS))
run_apt_network update fake_apt

if (( attempts != 2 )); then
  echo "expected two apt attempts, got ${attempts}" >&2
  exit 1
fi
if [[ "${attempt_limits[*]}" != "5 5" ]]; then
  echo "expected two five-second limits, got: ${attempt_limits[*]}" >&2
  exit 1
fi
if grep -q 'azure\.archive\.ubuntu\.com' "$APT_MIRRORS_FILE"; then
  echo "expected the retry to remove the Azure mirror" >&2
  exit 1
fi
if ! grep -q 'archive\.ubuntu\.com' "$APT_MIRRORS_FILE"; then
  echo "expected the retry to preserve the Ubuntu archive mirror" >&2
  exit 1
fi

echo "setup-zakura-build retry test passed"

# A stalled download must also retry while installation still has time left.
attempts=0
attempt_limits=()
apt_deadline=$((SECONDS + APT_BUDGET_SECONDS))
run_apt_network download fake_apt
[[ "$attempts" == 2 && "${attempt_limits[*]}" == '5 5' ]]

# An exhausted shared budget must not start another network attempt.
apt_deadline=$((SECONDS + 59))
if run_apt_network download fake_apt; then
  echo 'expected an exhausted package budget to fail' >&2
  exit 1
fi
[[ "$attempts" == 2 ]]

# Installation must use cached packages and propagate failure without retrying.
install_attempts=0
apt-get() {
  install_attempts=$((install_attempts + 1))
  [[ " $* " == *' --no-download '* ]] || return 99
  if [[ "${INSTALL_PROTOC:-false}" == true ]]; then
    [[ " $* " == *' protobuf-compiler '* ]] || return 99
  else
    [[ " $* " != *' protobuf-compiler '* ]] || return 99
  fi
  return 100
}
apt_deadline=$((SECONDS + APT_BUDGET_SECONDS))
status=0
run_apt_install || status=$?
[[ "$status" == 100 && "$install_attempts" == 1 ]]

echo 'setup-zakura-build download, budget, and install tests passed'

# The cache key names the runner image, its architecture, and the package list.
outputs=$(ImageOS=ubuntu26 ImageVersion=20261122.9 RUNNER_ARCH=X64 print_cache_outputs)
[[ "$outputs" == 'key=ubuntu-packages-ubuntu26-20261122.9-X64-librocksdb-dev'* ]]
[[ "$outputs" == *$'\n'"path=$APT_CACHE_DIR/*.deb" ]]
# A runner that doesn't name its image gets no cache.
[[ -z "$(ImageOS='' ImageVersion='' RUNNER_ARCH='' print_cache_outputs)" ]]

# A cache hit installs the saved files and never contacts a mirror.
mkdir -p "$APT_CACHE_DIR"
touch "$APT_CACHE_DIR/librocksdb-dev_1_amd64.deb"
(
  GITHUB_ENV="$test_dir/github-env"
  apt_calls=0
  # The sudo and timeout test doubles call this function in the current shell.
  # shellcheck disable=SC2329
  apt-get() {
    apt_calls=$((apt_calls + 1))
    if [[ " $* " != *" --no-download $APT_CACHE_DIR/librocksdb-dev_1_amd64.deb " ]]; then
      echo "expected only the cached install, got: apt-get $*" >&2
      exit 1
    fi
  }
  main
  [[ "$apt_calls" == 1 ]]
  grep -qx 'ROCKSDB_LIB_DIR=/usr/lib/' "$GITHUB_ENV"
)

# The install double above rejects every install, so saved files fall back to
# the mirrors.
install_attempts=0
if install_cached_packages; then
  echo 'expected a rejected cached install to fall back to the mirrors' >&2
  exit 1
fi
[[ "$install_attempts" == 1 ]]

# Without saved files, the mirrors are used directly.
rm "$APT_CACHE_DIR"/*.deb
install_attempts=0
if install_cached_packages; then
  echo 'expected an empty cache to use the mirrors' >&2
  exit 1
fi
[[ "$install_attempts" == 0 ]]

echo 'setup-zakura-build package cache tests passed'

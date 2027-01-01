#!/usr/bin/env bash
# Checks the `runtime-distroless` image: IMAGE is the image under test, and
# RUNTIME_IMAGE is the `runtime` image built from the same commit.
set -euo pipefail

: "${IMAGE:?}" "${RUNTIME_IMAGE:?}"

container=zakura-distroless
volume=zakura-distroless-cache
workdir=$(mktemp -d)

cleanup() {
  status=$?
  trap - EXIT
  if ((status != 0)); then
    docker logs "$container" 2>&1 || true
  fi
  docker rm --force "$container" >/dev/null 2>&1 || true
  docker volume rm --force "$volume" >/dev/null 2>&1 || true
  rm -rf "$workdir"
  exit "$status"
}
trap cleanup EXIT

# Waits until the container has logged every given line.
wait_for_logs() {
  local logs line missing
  for _ in {1..60}; do
    logs=$(docker logs "$container" 2>&1)
    missing=
    for line in "$@"; do
      grep -Fq "$line" <<<"$logs" || missing=$line
    done
    [[ -z $missing ]] && return 0
    if [[ $(docker inspect --format '{{.State.Running}}' "$container") != true ]]; then
      echo "container exited before it logged: $missing" >&2
      return 1
    fi
    sleep 1
  done
  echo "container did not log within 60 seconds: $missing" >&2
  return 1
}

echo "Image contract"
test "$(docker inspect --format '{{.Config.User}}' "$IMAGE")" = "10001:10001"
docker run --rm "$IMAGE" --version
docker run --rm "$IMAGE" rollback-state --help >/dev/null
docker run --rm "$IMAGE" prune-state --help >/dev/null

docker create --name "$container" "$IMAGE" >/dev/null
docker export "$container" | tar -t >"$workdir/files"
docker cp "$container:/usr/local/bin/zakurad" "$workdir/distroless"
docker rm "$container" >/dev/null
if grep -E '(^|/)(sh|bash|dash|busybox|apt|apt-get|dpkg|curl)$' "$workdir/files"; then
  echo "the image must not contain a shell, a package manager or curl" >&2
  exit 1
fi

docker create --name "$container" "$RUNTIME_IMAGE" >/dev/null
docker cp "$container:/usr/local/bin/zakurad" "$workdir/runtime"
docker rm "$container" >/dev/null
cmp "$workdir/distroless" "$workdir/runtime"

echo "Default start with a new named volume"
docker run --detach --name "$container" \
  --volume "$volume:/home/zebra/.cache/zakura" \
  "$IMAGE" >/dev/null
wait_for_logs \
  "No config file provided, using default configuration" \
  "Zcash network: Mainnet" \
  "Opened Zakura state cache at /home/zebra/.cache/zakura"
docker rm --force "$container" >/dev/null

echo "Read-only root filesystem without capabilities"
docker run --detach --name "$container" \
  --cap-drop=ALL \
  --read-only \
  --tmpfs /home/zebra/.cache:rw,size=64m,uid=0,gid=10001,mode=0770 \
  --env ZAKURA_NETWORK__NETWORK=Regtest \
  "$IMAGE" >/dev/null
wait_for_logs "Opened Zakura state cache at /home/zebra/.cache/zakura"
docker rm --force "$container" >/dev/null

echo "Config file and environment overrides"
docker run --detach --name "$container" \
  --volume "$PWD/crates/zakurad/tests/common/configs/custom-conf.toml:/tmp/custom-conf.toml:ro" \
  --env ZAKURA_NETWORK__NETWORK=Testnet \
  --env ZAKURA_RPC__LISTEN_ADDR=127.0.0.1:28232 \
  --env ZAKURA_RPC__ENABLE_COOKIE_AUTH=true \
  --env ZAKURA_RPC__COOKIE_DIR=/tmp/zakura-cookie \
  --env ZAKURA_STATE__CACHE_DIR=/tmp/zakura-cache \
  "$IMAGE" --config /tmp/custom-conf.toml start >/dev/null
wait_for_logs \
  "Zcash network: Testnet" \
  "peerset_initial_target_size=25" \
  "Opened Zakura state cache at /tmp/zakura-cache" \
  "RPC auth cookie written to disk" \
  "Opened RPC endpoint at 127.0.0.1:28232"

echo "All checks passed"

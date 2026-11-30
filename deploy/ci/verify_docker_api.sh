#!/usr/bin/env bash
set -euo pipefail

image="${1:-fleetpilot-ci:api}"
container=$(docker run -d --read-only --cap-drop ALL \
  --security-opt no-new-privileges --tmpfs /tmp:rw,noexec,nosuid \
  --tmpfs /var/lib/fleetpilot:rw,uid=10001,gid=10001,mode=0750 \
  -p 127.0.0.1::8000 "$image")

cleanup() {
  local status=$?
  if (( status != 0 )); then
    docker inspect --format '{{json .State}}' "$container" >&2 || true
    docker logs "$container" >&2 || true
  fi
  docker rm -f "$container" >/dev/null || exit 1
}
trap cleanup EXIT

address=$(docker port "$container" 8000/tcp)
for ((attempt = 1; attempt <= 20; attempt++)); do
  state=$(docker inspect --format '{{.State.Status}}' "$container")
  if [[ "$state" != running ]]; then
    printf 'FleetPilot stopped before readiness (state: %s).\n' "$state" >&2
    exit 1
  fi
  # The published Docker port can reset connections before Uvicorn binds.
  if code=$(curl --noproxy '*' --silent --show-error --fail --max-time 2 \
      --output /dev/null --write-out '%{http_code}' "http://$address/ready") && [[ "$code" == 200 ]]; then
    test "$(docker exec "$container" id -u)" = 10001
    printf 'FleetPilot ready as UID 10001 (attempt %d).\n' "$attempt"
    exit 0
  fi
  if (( attempt < 20 )); then
    sleep 1
  fi
done

printf 'FleetPilot did not become ready after %d attempts (last HTTP code: %s).\n' 20 "$code" >&2
exit 1

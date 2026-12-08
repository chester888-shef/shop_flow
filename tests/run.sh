#!/usr/bin/env bash
# Unit, contract and integration tests. Each service has its own `app` package,
# so every directory runs in a separate pytest process. Integration needs Docker.
# Usage: bash tests/run.sh [extra pytest arguments, e.g. -m "not integration"]
set -uo pipefail
cd "$(dirname "$0")/.."
# Colima keeps its socket in the home directory; containers must mount the VM path.
endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}' 2>/dev/null || true)
if [[ "$endpoint" == *colima* ]]; then
  export DOCKER_HOST="${DOCKER_HOST:-$endpoint}"
  export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
fi
status=0
for target in tests/common tests/contracts tests/broker services/*/tests; do
  printf '\n== %s\n' "$target"
  python -m pytest -q "$target" "$@"
  code=$?
  # 5 means every test was deselected.
  (( code == 0 || code == 5 )) || status=1
done
exit $status

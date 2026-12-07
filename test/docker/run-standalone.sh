#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
NATIVE_BIN=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --native)
      NATIVE_BIN="${2:-}"
      if [[ -z "$NATIVE_BIN" ]]; then
        echo "[run-standalone] ERROR: --native requires a binary path" >&2
        exit 1
      fi
      shift 2
      ;;
    *)
      echo "[run-standalone] Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

CONTAINER_NAME="hyper-nats-standalone-$$"
PORT=14222

cleanup() {
  docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "[run-standalone] Starting nats:2.12-alpine -js on 127.0.0.1:${PORT}..."
docker run -d --name "$CONTAINER_NAME" \
  -p "127.0.0.1:${PORT}:4222" \
  nats:2.12-alpine -js >/dev/null

echo "[run-standalone] Waiting for NATS server readiness..."
for _ in $(seq 1 50); do
  if bash -c "exec 3<>/dev/tcp/127.0.0.1/${PORT}" 2>/dev/null; then
    break
  fi
  sleep 0.1
done

cd "$ROOT_DIR"
if [[ -n "$NATIVE_BIN" ]]; then
  echo "[run-standalone] Running native binary: $NATIVE_BIN"
  NATS_URL="nats://127.0.0.1:${PORT}" "$NATIVE_BIN"
else
  echo "[run-standalone] Running standalone integration tests..."
  NATS_URL="nats://127.0.0.1:${PORT}" NATS_INTEGRATION_LIVE=1 \
    node --test "test/integration/standalone.test.ts"
fi

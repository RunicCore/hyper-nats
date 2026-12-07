#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
NET_NAME="hyper-nats-cluster-net-$$"
C1="hyper-nats-c1-$$"
C2="hyper-nats-c2-$$"
C3="hyper-nats-c3-$$"

cleanup() {
  docker rm -f "$C1" "$C2" "$C3" >/dev/null 2>&1 || true
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "[run-cluster] Creating Docker network $NET_NAME..."
docker network create "$NET_NAME" >/dev/null

ROUTES="nats://${C1}:6222,nats://${C2}:6222,nats://${C3}:6222"

start_node() {
  local name="$1"
  local port="$2"
  local http_port="$3"
  docker run -d --name "$name" --network "$NET_NAME" \
    -p "127.0.0.1:${port}:4222" \
    -p "127.0.0.1:${http_port}:8222" \
    nats:2.12-alpine \
    -js \
    -m 8222 \
    -sd /tmp/jetstream \
    --server_name "$name" \
    --cluster_name hyper_nats_cluster \
    --cluster nats://0.0.0.0:6222 \
    --routes "$ROUTES" \
    --client_advertise "127.0.0.1:${port}" >/dev/null
}

echo "[run-cluster] Starting 3-node Raft JetStream cluster on 14322, 14323, 14324..."
start_node "$C1" 14322 18322
start_node "$C2" 14323 18323
start_node "$C3" 14324 18324

READY=0
for _ in $(seq 1 60); do
  if curl -sf http://127.0.0.1:18322/jsz 2>/dev/null | grep -q '"leader": "hyper-nats-c'; then
    READY=1
    break
  fi
  sleep 0.25
done
if [ "$READY" -ne 1 ]; then
  echo "[run-cluster] Raft meta leader not elected in time; logs:" >&2
  docker logs "$C1" >&2 || true
  exit 1
fi

cd "$ROOT_DIR"
echo "[run-cluster] Running 3-node cluster integration tests..."
NATS_CLUSTER_LIVE=1 \
NATS_CLUSTER_URLS="nats://127.0.0.1:14322,nats://127.0.0.1:14323,nats://127.0.0.1:14324" \
NATS_CLUSTER_CONTAINERS="${C1},${C2},${C3}" \
  node --test "test/integration/cluster.test.ts"

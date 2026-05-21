#!/usr/bin/env bash
#
# Run the slatedb-search S3 benchmark against a real, networked S3-compatible
# object store (RustFS), at several injected-latency levels.
#
# It brings up the docker/compose.yml stack (RustFS + Toxiproxy), builds the
# `s3_bench` example, and runs it three times — with no added latency, then with
# Toxiproxy simulating a couple of S3 round-trip latencies.
#
# Usage:   bash scripts/s3-bench.sh
# Docs:    docker/compose.yml

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

COMPOSE="docker compose -f docker/compose.yml"
TOXIPROXY_API="http://localhost:8474"

export S3_ENDPOINT="http://localhost:9000"
export S3_REGION="us-east-1"
export S3_ACCESS_KEY="ftsaccesskey"
export S3_SECRET_KEY="ftssecretkey"
export S3_BUCKET="slatedb-search"
export FTS_DOCS="${FTS_DOCS:-2000}"

if ! docker info >/dev/null 2>&1; then
  echo "error: Docker does not appear to be running." >&2
  exit 1
fi

echo "==> starting the RustFS + Toxiproxy stack"
$COMPOSE up -d

echo "==> waiting for RustFS to become reachable through Toxiproxy"
ready=""
for _ in $(seq 1 60); do
  if curl -sf "http://localhost:9000/health" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
if [ -z "$ready" ]; then
  echo "error: RustFS did not become reachable in time." >&2
  $COMPOSE logs --tail 30 rustfs toxiproxy >&2 || true
  exit 1
fi
# Make sure the one-shot bucket creation has finished.
$COMPOSE wait createbucket >/dev/null 2>&1 || true
echo "==> stack is ready"
echo

echo "==> building the benchmark (release)"
cargo build --release --example s3_bench
echo

# Remove any existing toxic, optionally add a latency toxic, then run the bench.
run_scenario() {
  local label="$1" latency_ms="$2"
  curl -sf -X DELETE "$TOXIPROXY_API/proxies/rustfs/toxics/s3-latency" >/dev/null 2>&1 || true
  if [ "$latency_ms" -gt 0 ]; then
    curl -sf -X POST "$TOXIPROXY_API/proxies/rustfs/toxics" \
      -H 'Content-Type: application/json' \
      -d "{\"name\":\"s3-latency\",\"type\":\"latency\",\"stream\":\"downstream\",\"attributes\":{\"latency\":$latency_ms,\"jitter\":$((latency_ms / 5))}}" \
      >/dev/null
  fi
  echo "────────────────────────────────────────────────────────────────"
  echo "  $label"
  echo "────────────────────────────────────────────────────────────────"
  cargo run --release --quiet --example s3_bench
  echo
}

run_scenario "RustFS over localhost  (no added latency)"     0
run_scenario "RustFS + 30ms simulated S3 round-trip latency" 30
run_scenario "RustFS + 80ms simulated S3 round-trip latency" 80

# Leave Toxiproxy clean.
curl -sf -X DELETE "$TOXIPROXY_API/proxies/rustfs/toxics/s3-latency" >/dev/null 2>&1 || true

echo "==> done — the stack is still running"
echo "    console:    http://localhost:9001  (ftsaccesskey / ftssecretkey)"
echo "    tear down:  $COMPOSE down -v"

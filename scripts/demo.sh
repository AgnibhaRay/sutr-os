#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

echo "==> Starting Postgres + Temporal via Docker Compose..."
docker compose up -d

for i in $(seq 1 30); do
  if docker compose exec -T postgres psql -U kedon -d kedon -c "SELECT 1" >/dev/null 2>&1 \
     && curl -sf http://127.0.0.1:8233 >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

echo "==> Building binaries..."
mkdir -p bin
go build -o bin/api ./cmd/api
go build -o bin/worker ./cmd/worker
go build -o bin/sim ./cmd/sim

API_PID="" WORKER_LOOP_PID="" SIM_PID=""
cleanup() {
  echo ""
  echo "==> Stopping Kedon fleet..."
  kill $SIM_PID $API_PID $WORKER_LOOP_PID 2>/dev/null || true
  pkill -P $$ 2>/dev/null || true
}
trap cleanup EXIT INT TERM

./bin/api &
API_PID=$!

for i in $(seq 1 20); do
  curl -sf http://127.0.0.1:8080/healthz >/dev/null && break
  sleep 0.5
done

# First worker runs in chaos mode: kills itself right after the first bank transfer.
# The supervisor restarts a clean worker so you can watch crash recovery live.
(
  KEDON_CHAOS_CRASH_AFTER_TRANSFER=true ./bin/worker || true
  echo ""
  echo "=================================================================="
  echo "  💥 WORKER CRASHED AFTER BANK TRANSFER (exit 137) — RECOVERING"
  echo "  Starting replacement worker. Watch Temporal replay safely with"
  echo "  ZERO duplicate payout."
  echo "=================================================================="
  echo ""
  exec ./bin/worker
) &
WORKER_LOOP_PID=$!

sleep 2

echo ""
echo "=================================================================="
echo "  Kedon Fleet Console : http://localhost:8080"
echo "  Temporal Web UI     : http://localhost:8233"
echo "  Tap 'Needs you' in the console whenever an agent escalates."
echo "  Press Ctrl+C to stop."
echo "=================================================================="
echo ""

./bin/sim -order &
SIM_PID=$!

wait

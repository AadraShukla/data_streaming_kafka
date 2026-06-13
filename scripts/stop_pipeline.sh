#!/usr/bin/env bash
# Gracefully stop producer, Spark job, and Kafka.

set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_ROOT"

echo "Stopping pipeline…"

if [[ -f ".pipeline.pids" ]]; then
  read -r PRODUCER_PID SPARK_PID < .pipeline.pids
  echo "  Stopping producer (PID $PRODUCER_PID)…"
  kill "$PRODUCER_PID" 2>/dev/null || true
  echo "  Stopping Spark (PID $SPARK_PID)…"
  kill "$SPARK_PID" 2>/dev/null || true
  rm .pipeline.pids
fi

echo "  Stopping Docker Compose…"
docker compose down

echo "Done."

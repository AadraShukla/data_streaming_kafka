#!/usr/bin/env bash
# Start the full pipeline: Kafka → Producer → Spark → Dashboard

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_ROOT"

echo "==================================================="
echo "  Real-Time Stock Streaming Pipeline"
echo "==================================================="

# ── 1. Kafka ──────────────────────────────────────────
echo "[1/4] Starting Kafka (Docker Compose)…"
docker compose up -d
echo "      Waiting for Kafka to be healthy…"
until docker compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 &>/dev/null; do
  sleep 3
done
echo "      Kafka is ready."
echo "      Kafka UI → http://localhost:8080"

# ── 2. Python deps ────────────────────────────────────
echo "[2/4] Checking Python dependencies…"
pip install -q -r requirements.txt

# ── 3. Producer ───────────────────────────────────────
echo "[3/4] Starting Kafka producer (background)…"
PYTHONPATH="$PROJECT_ROOT" python -m producer.kafka_producer &
PRODUCER_PID=$!
echo "      Producer PID: $PRODUCER_PID"

# ── 4. Spark streaming ────────────────────────────────
echo "[4/4] Starting PySpark streaming job (background)…"
PYTHONPATH="$PROJECT_ROOT" python -m streaming.spark_streaming &
SPARK_PID=$!
echo "      Spark PID: $SPARK_PID"

echo ""
echo "==================================================="
echo "  Pipeline running!"
echo "  Kafka UI  → http://localhost:8080"
echo "  Dashboard → run:  streamlit run dashboard/app.py"
echo ""
echo "  To stop:  ./scripts/stop_pipeline.sh"
echo "  PIDs stored in .pipeline.pids"
echo "==================================================="

echo "$PRODUCER_PID $SPARK_PID" > "$PROJECT_ROOT/.pipeline.pids"

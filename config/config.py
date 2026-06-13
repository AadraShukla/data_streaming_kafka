import os
from pathlib import Path

ROOT_DIR = Path(__file__).parent.parent

# ── Kafka ──────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "stock-ticks")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "spark-streaming-group")

# ── Producer ───────────────────────────────────────────────────────────────────
PRODUCE_INTERVAL_MS = int(os.getenv("PRODUCE_INTERVAL_MS", "200"))  # ticks/sec = 1000/interval
SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "META", "NVDA", "NFLX"]
INITIAL_PRICES = {
    "AAPL": 185.00,
    "GOOGL": 140.50,
    "MSFT": 375.00,
    "AMZN": 178.00,
    "TSLA": 245.00,
    "META": 490.00,
    "NVDA": 620.00,
    "NFLX": 480.00,
}

# ── Storage ────────────────────────────────────────────────────────────────────
DELTA_BASE_PATH = os.getenv("DELTA_BASE_PATH", str(ROOT_DIR / "delta"))
DELTA_RAW_PATH = f"{DELTA_BASE_PATH}/stock_raw"
DELTA_AGG_PATH = f"{DELTA_BASE_PATH}/stock_aggregated"
CHECKPOINT_BASE = str(ROOT_DIR / "checkpoints")
CHECKPOINT_RAW = f"{CHECKPOINT_BASE}/raw"
CHECKPOINT_AGG = f"{CHECKPOINT_BASE}/aggregated"

# ── Streaming ──────────────────────────────────────────────────────────────────
WATERMARK_DELAY = "10 seconds"
AGG_WINDOW_DURATION = "1 minute"
AGG_SLIDE_DURATION = "30 seconds"   # sliding window (overlapping)
TRIGGER_INTERVAL = "5 seconds"

# ── Spark ──────────────────────────────────────────────────────────────────────
SPARK_APP_NAME = "StockTickStreaming"
SPARK_PACKAGES = ",".join([
    "io.delta:delta-spark_2.12:3.1.0",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
])

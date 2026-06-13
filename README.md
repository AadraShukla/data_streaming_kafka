# Real-Time Stock Streaming Pipeline

**Kafka → PySpark Structured Streaming → Delta Lake → Streamlit**

100 % free, no cloud accounts required.

```
Synthetic           Kafka           PySpark              Delta Lake        Streamlit
Stock Ticks  ──►  (Docker)  ──►  Structured  ──►  ┌──────────────┐  ──►  Dashboard
(GBM model)                      Streaming         │ stock_raw    │       (live charts)
                                                    │ stock_aggr.. │
                                                    └──────────────┘
```

---

## Tech stack

| Layer | Tool | Cost |
|---|---|---|
| Message broker | Apache Kafka (via Docker) | Free |
| Stream processor | PySpark 3.5 Structured Streaming | Free |
| Storage | Delta Lake 3.1 (local Parquet + transaction log) | Free |
| Dashboard | Streamlit + Plotly | Free |
| Dataset | Synthetic OHLCV ticks (Geometric Brownian Motion) | Free |

---

## Quick start (3 terminals)

### Prerequisites
- Docker & Docker Compose
- Python 3.10+
- Java 11+ (required by PySpark)

```bash
# Clone & install
git clone <repo>
cd data_streaming_kafka
pip install -r requirements.txt
```

### Terminal 1 – Kafka
```bash
make kafka-up
# Kafka UI available at http://localhost:8080
```

### Terminal 2 – Kafka Producer
```bash
make producer
# Sends ~40 stock ticks/sec across 8 symbols
```

### Terminal 3 – PySpark Streaming Job
```bash
make streaming
# First run downloads Spark packages (~200 MB, one-time)
# Writes to ./delta/stock_raw and ./delta/stock_aggregated
```

### Terminal 4 – Dashboard
```bash
make dashboard
# Opens at http://localhost:8501
```

---

## Project structure

```
.
├── docker-compose.yml          # Kafka + Zookeeper + Kafka UI
├── requirements.txt
├── Makefile
├── config/
│   └── config.py               # All tuneable settings
├── producer/
│   ├── data_generator.py       # GBM synthetic OHLCV generator
│   └── kafka_producer.py       # Publishes to `stock-ticks` topic
├── streaming/
│   ├── schema.py               # PySpark StructType definitions
│   ├── transformations.py      # parse → enrich → aggregate (pure functions)
│   └── spark_streaming.py      # SparkSession + streaming queries + Delta sinks
├── dashboard/
│   └── app.py                  # Streamlit live dashboard
├── scripts/
│   ├── start_pipeline.sh       # One-shot start
│   └── stop_pipeline.sh        # Graceful stop
└── tests/
    ├── test_data_generator.py  # Unit tests (no Spark)
    └── test_transformations.py # PySpark transformation tests
```

---

## What the pipeline does

### Producer (`producer/`)
- Simulates 8 NYSE symbols (AAPL, GOOGL, MSFT, AMZN, TSLA, META, NVDA, NFLX)
- Geometric Brownian Motion price model — realistic random-walk ticks
- Publishes JSON OHLCV messages to Kafka topic `stock-ticks`
- Configurable rate via `PRODUCE_INTERVAL_MS` (default: 200 ms → 5 ticks/symbol/sec)

### Spark Streaming (`streaming/`)
1. **parse** – decode Kafka bytes → typed columns via `from_json`
2. **enrich** – add `price_range`, `mid_price`, `tick_return`, `notional`
3. **sink 1** – append every tick to `delta/stock_raw/` (with checkpointing)
4. **aggregate** – sliding 1-min window (30-sec slide) per symbol:
   - window OHLCV, tick count, total volume, total notional, VWAP, close stddev
5. **sink 2** – append aggregates to `delta/stock_aggregated/`

Watermark of 10 seconds handles late-arriving events and bounds state.

### Dashboard (`dashboard/`)
- Reads Delta tables with `deltalake` Python library (no JVM needed in dashboard)
- Auto-refreshes every N seconds (configurable via sidebar)
- Charts: price line, all-symbols bar, volume bars, VWAP line, 1-min candlestick
- KPI metrics: last price, volume, high, low, tick count

---

## Configuration

All settings are in `config/config.py` and can be overridden via environment variables:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC_RAW` | `stock-ticks` | Kafka topic |
| `PRODUCE_INTERVAL_MS` | `200` | Ms between producer tick bursts |
| `DELTA_BASE_PATH` | `./delta` | Root for Delta tables |
| `WATERMARK_DELAY` | `10 seconds` | Late data tolerance |
| `AGG_WINDOW_DURATION` | `1 minute` | Aggregation window size |
| `AGG_SLIDE_DURATION` | `30 seconds` | Window slide interval |
| `TRIGGER_INTERVAL` | `5 seconds` | Spark micro-batch interval |

---

## Running tests

```bash
make test
```

- `tests/test_data_generator.py` – pure Python, no Spark required
- `tests/test_transformations.py` – local Spark session, downloads packages on first run

---

## Why Delta Lake instead of Snowflake?

Delta Lake is the open-source equivalent for local/on-prem use:

| Feature | Snowflake | Delta Lake |
|---|---|---|
| ACID transactions | ✅ | ✅ |
| Schema enforcement | ✅ | ✅ |
| Time travel | ✅ | ✅ (via `VERSION AS OF`) |
| Streaming ingest | ✅ | ✅ (native with Spark) |
| Cost | Paid | Free |
| Requires cloud | Yes | No |

For production you would replace the `delta/` path with an S3/GCS/ADLS URI and
add the appropriate cloud connector jars — the Spark code stays the same.

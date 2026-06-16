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

| Layer | Tool | Version |
|---|---|---|
| Message broker | Apache Kafka (via Docker) | 7.x |
| Stream processor | PySpark Structured Streaming | 3.5.3 |
| Storage format | Delta Lake (local Parquet + transaction log) | 3.1.0 |
| Dashboard | Streamlit + Plotly | 1.41 / 5.18 |
| Dataset | Synthetic OHLCV ticks — Geometric Brownian Motion | — |
| Package manager | uv | latest |

---

## Quick start

### Prerequisites
- Docker Desktop (running)
- Python 3.10+ (64-bit)
- Java 8+ **64-bit** (required by PySpark — verify with `java -version`, must say "64-Bit Server VM")

### Windows — one command

Double-click **`start.bat`** (or run it from any terminal).

**First run** (~2 min): automatically downloads Hadoop Windows binaries (`winutils.exe` + `hadoop.dll`) to `C:\hadoop\bin`, installs all Python dependencies via `uv sync`, then launches the full pipeline in three titled windows.

**Subsequent runs**: skips setup and opens the pipeline windows immediately.

```
start.bat          ← launch everything
stop.bat           ← stop everything cleanly
```

### macOS / Linux — four terminals

```bash
# Clone & install
git clone <repo>
cd data_streaming_kafka
pip install uv
uv sync --all-groups

# Terminal 1 – Kafka
make kafka-up          # Kafka UI → http://localhost:8080

# Terminal 2 – Producer
make producer          # ~5 ticks/symbol/sec across 8 symbols

# Terminal 3 – Spark Streaming
make streaming         # First run downloads Spark JARs (~200 MB, one-time)
                       # Writes to ./delta/stock_raw + ./delta/stock_aggregated

# Terminal 4 – Dashboard
make dashboard         # http://localhost:8501
```

---

## Project structure

```
.
├── start.bat                       # Windows: one-click launch (setup + run)
├── stop.bat                        # Windows: stop all components
├── docker-compose.yml              # Kafka + Zookeeper + Kafka UI
├── pyproject.toml                  # uv/PEP 517 dependency spec
├── requirements.txt                # pip-compatible mirror of pyproject.toml
├── Makefile                        # make install / producer / streaming / dashboard / test
├── config/
│   └── config.py                   # All tuneable settings (env-var overridable)
├── producer/
│   ├── data_generator.py           # GBM synthetic OHLCV generator
│   └── kafka_producer.py           # Publishes to `stock-ticks` Kafka topic
├── streaming/
│   ├── schema.py                   # PySpark StructType definitions
│   ├── transformations.py          # parse → enrich → aggregate (pure functions)
│   └── spark_streaming.py          # SparkSession + streaming queries + Delta sinks
├── dashboard/
│   └── app.py                      # Streamlit live dashboard (reads Delta, no JVM)
├── scripts/
│   ├── run_producer.bat            # Windows: producer launcher with env vars
│   ├── run_streaming.bat           # Windows: streaming launcher (sets JAVA_TOOL_OPTIONS)
│   ├── run_dashboard.bat           # Windows: dashboard launcher
│   ├── start_pipeline.sh           # macOS/Linux: one-shot start
│   └── stop_pipeline.sh            # macOS/Linux: graceful stop
├── .claude/
│   └── commands/                   # Claude Code project skills (slash commands)
│       ├── pipeline-status.md      # /pipeline-status  — check what's running
│       ├── reset-data.md           # /reset-data       — clear Delta + checkpoints
│       ├── show-logs.md            # /show-logs        — recent component output
│       └── fix-windows-setup.md   # /fix-windows-setup — diagnose Hadoop/Java issues
└── tests/
    ├── test_data_generator.py      # Unit tests — no Spark required
    └── test_transformations.py     # PySpark transformation tests
```

---

## What the pipeline does

### Producer (`producer/`)
- Simulates 8 NYSE symbols: AAPL, GOOGL, MSFT, AMZN, TSLA, META, NVDA, NFLX
- Geometric Brownian Motion price model — realistic random-walk tick generation
- Publishes JSON OHLCV messages to Kafka topic `stock-ticks`
- Configurable rate via `PRODUCE_INTERVAL_MS` (default: 200 ms → ~5 ticks/symbol/sec)

### Spark Streaming (`streaming/`)
1. **parse** — decode Kafka bytes → typed columns via `from_json`
2. **enrich** — compute `price_range`, `mid_price`, `tick_return`, `notional`
3. **sink 1** — append every tick to `delta/stock_raw/` (checkpointed)
4. **aggregate** — sliding 1-min window (30-sec slide) per symbol: OHLCV, tick count, total volume, VWAP, close stddev
5. **sink 2** — append window aggregates to `delta/stock_aggregated/`

Watermark of 10 seconds handles late-arriving events and bounds stateful operator memory.

### Dashboard (`dashboard/`)
- Reads Delta tables with the `deltalake` Python library — no JVM or Spark session needed
- Auto-refreshes every N seconds (configurable via sidebar)
- Charts: price line, all-symbols bar, volume bars, VWAP line, 1-min candlestick
- KPI metrics: last price, 24h volume, high, low, tick count

---

## Configuration

All settings live in `config/config.py` and can be overridden with environment variables:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Kafka broker (use IP, not `localhost`, on Windows) |
| `KAFKA_TOPIC_RAW` | `stock-ticks` | Kafka topic name |
| `PRODUCE_INTERVAL_MS` | `200` | Milliseconds between producer tick bursts |
| `DELTA_BASE_PATH` | `./delta` | Root directory for Delta tables |
| `WATERMARK_DELAY` | `10 seconds` | Late-data tolerance for streaming aggregates |
| `AGG_WINDOW_DURATION` | `1 minute` | Tumbling/sliding window size |
| `AGG_SLIDE_DURATION` | `30 seconds` | Window slide interval |
| `TRIGGER_INTERVAL` | `5 seconds` | Spark micro-batch processing interval |

---

## Running tests

```bash
make test
# or
uv run pytest tests/ -v
```

- `tests/test_data_generator.py` — pure Python, no Spark required
- `tests/test_transformations.py` — local SparkSession, downloads JARs on first run

---

## Windows notes

PySpark on Windows requires Hadoop native binaries. `start.bat` handles this automatically, but if you run scripts manually:

```powershell
# These must be set in every terminal that runs the streaming job
$env:HADOOP_HOME        = "C:\hadoop"
$env:PATH               = "C:\hadoop\bin;$env:PATH"
$env:JAVA_TOOL_OPTIONS  = "-Djava.library.path=C:\hadoop\bin"
$env:PYTHONPATH         = "."
```

`JAVA_TOOL_OPTIONS` is critical — it must be set **before** `python` is invoked so the JVM subprocess inherits it at startup. Setting `spark.driver.extraJavaOptions` in Spark config is too late; Hadoop's `NativeCodeLoader` fires during JVM initialisation before Spark config is applied.

---

## Why Delta Lake instead of Snowflake?

Delta Lake is the open-source equivalent for local/on-prem use:

| Feature | Snowflake | Delta Lake |
|---|---|---|
| ACID transactions | ✅ | ✅ |
| Schema enforcement | ✅ | ✅ |
| Time travel | ✅ | ✅ (`VERSION AS OF`) |
| Streaming ingest | ✅ | ✅ (native with Spark) |
| Cost | Paid | Free |
| Requires cloud | Yes | No |

For production, replace the `delta/` path with an S3/GCS/ADLS URI and add the appropriate cloud connector JARs — the Spark streaming code stays unchanged.

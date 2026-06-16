"""
PySpark Structured Streaming job.

Topology:
  Kafka (stock-ticks)
    → parse + enrich
    → [1] Delta raw table  (append, one row per tick)
    → [2] Delta aggregated (sliding window OHLCV per symbol)
"""

import logging
import os
import sys

# Allow running as `python -m streaming.spark_streaming` from project root
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

# ── Windows: make hadoop.dll discoverable before the JVM subprocess starts ────
# spark.driver.extraJavaOptions is too late — NativeCodeLoader's static
# initializer fires at JVM startup before Spark config is applied.
# JAVA_TOOL_OPTIONS is read by every JVM at process launch, so setting it in
# the parent Python env before getOrCreate() spawns the gateway JVM works.
if os.name == "nt":
    _hadoop_bin = os.path.join(os.environ.get("HADOOP_HOME", r"C:\hadoop"), "bin")
    _jto = os.environ.get("JAVA_TOOL_OPTIONS", "")
    if "java.library.path" not in _jto:
        os.environ["JAVA_TOOL_OPTIONS"] = f"-Djava.library.path={_hadoop_bin} {_jto}".strip()
    if _hadoop_bin.lower() not in os.environ.get("PATH", "").lower():
        os.environ["PATH"] = _hadoop_bin + os.pathsep + os.environ.get("PATH", "")

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from config.config import (
    CHECKPOINT_AGG,
    CHECKPOINT_RAW,
    DELTA_AGG_PATH,
    DELTA_RAW_PATH,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_RAW,
    SPARK_APP_NAME,
    SPARK_KAFKA_PACKAGE,
    TRIGGER_INTERVAL,
)
from streaming.transformations import aggregate_stream, enrich_stream, parse_kafka_value

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
)
log = logging.getLogger(__name__)


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName(SPARK_APP_NAME)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
    )
    return configure_spark_with_delta_pip(builder, extra_packages=[SPARK_KAFKA_PACKAGE]).getOrCreate()


def read_kafka(spark: SparkSession):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def write_raw(enriched_df, checkpoint: str, path: str):
    """Write every tick to Delta in append mode."""
    return (
        enriched_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start(path)
    )


def write_aggregated(agg_df, checkpoint: str, path: str):
    """Write sliding-window aggregates to Delta (complete would OOM; use append + watermark)."""
    return (
        agg_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start(path)
    )


def main() -> None:
    log.info("Starting %s", SPARK_APP_NAME)
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw_kafka = read_kafka(spark)

    # ── Parse & enrich ────────────────────────────────────────────────────────
    parsed   = parse_kafka_value(raw_kafka)
    enriched = enrich_stream(parsed)
    agg      = aggregate_stream(enriched)

    # ── Sink 1 – raw ticks → Delta ────────────────────────────────────────────
    q_raw = write_raw(
        enriched_df=enriched.select(
            "trade_id", "symbol", "event_time",
            "open", "high", "low", "close", "volume",
            "price_range", "mid_price", "tick_return", "notional",
            "ingest_time",
        ),
        checkpoint=CHECKPOINT_RAW,
        path=DELTA_RAW_PATH,
    )

    # ── Sink 2 – windowed aggregates → Delta ──────────────────────────────────
    q_agg = write_aggregated(
        agg_df=agg,
        checkpoint=CHECKPOINT_AGG,
        path=DELTA_AGG_PATH,
    )

    log.info("Both streaming queries started. Awaiting termination…")
    log.info("  Raw ticks  → %s", DELTA_RAW_PATH)
    log.info("  Aggregates → %s", DELTA_AGG_PATH)

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        log.info("Interrupted. Stopping queries…")
        q_raw.stop()
        q_agg.stop()
    finally:
        spark.stop()
        log.info("Spark stopped.")


if __name__ == "__main__":
    main()

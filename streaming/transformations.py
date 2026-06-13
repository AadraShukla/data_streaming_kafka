"""Pure PySpark DataFrame transformations used by the streaming job."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from config.config import AGG_SLIDE_DURATION, AGG_WINDOW_DURATION, WATERMARK_DELAY
from streaming.schema import TICK_SCHEMA


def parse_kafka_value(df: DataFrame) -> DataFrame:
    """
    Decode the raw Kafka value bytes into typed columns.
    Adds `ingest_time` (processing time) and `event_time` (from message payload).
    """
    parsed = (
        df.select(
            F.from_json(F.col("value").cast("string"), TICK_SCHEMA).alias("data"),
            F.current_timestamp().alias("ingest_time"),
        )
        .select("data.*", "ingest_time")
        .withColumn("event_time", F.to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
        .drop("timestamp")
    )
    return parsed


def enrich_stream(df: DataFrame) -> DataFrame:
    """Add derived columns: price range, vwap proxy, and intraday return."""
    return df.withColumns({
        "price_range":   F.round(F.col("high") - F.col("low"), 4),
        "mid_price":     F.round((F.col("high") + F.col("low")) / 2, 4),
        "tick_return":   F.round((F.col("close") - F.col("open")) / F.col("open") * 100, 6),
        "notional":      F.round(F.col("close") * F.col("volume"), 2),
    })


def aggregate_stream(df: DataFrame) -> DataFrame:
    """
    Sliding window (AGG_WINDOW_DURATION / AGG_SLIDE_DURATION) aggregation per symbol.

    Watermark on `event_time` prevents unbounded state growth and handles late data.
    """
    return (
        df.withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(
            F.window("event_time", AGG_WINDOW_DURATION, AGG_SLIDE_DURATION).alias("window"),
            F.col("symbol"),
        )
        .agg(
            F.count("trade_id").alias("tick_count"),
            F.first("open").alias("window_open"),
            F.max("high").alias("window_high"),
            F.min("low").alias("window_low"),
            F.last("close").alias("window_close"),
            F.sum("volume").alias("total_volume"),
            F.sum("notional").alias("total_notional"),
            F.avg("close").alias("avg_close"),
            F.stddev("close").alias("close_stddev"),
            F.avg("tick_return").alias("avg_tick_return"),
        )
        .withColumns({
            "window_start": F.col("window.start"),
            "window_end":   F.col("window.end"),
            "vwap":         F.round(F.col("total_notional") / F.col("total_volume"), 4),
            "close_stddev": F.round(F.col("close_stddev"), 6),
            "avg_close":    F.round(F.col("avg_close"), 4),
        })
        .drop("window")
    )

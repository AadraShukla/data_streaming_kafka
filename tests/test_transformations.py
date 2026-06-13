"""
Unit tests for PySpark transformations.
Uses a local SparkSession with Delta extensions.
"""

import json
import pytest


@pytest.fixture(scope="session")
def spark():
    """Shared SparkSession for the test session (no Kafka, no Delta writes)."""
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    from config.config import SPARK_APP_NAME, SPARK_PACKAGES

    builder = (
        SparkSession.builder.master("local[2]")
        .appName(f"{SPARK_APP_NAME}-test")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
    )
    s = configure_spark_with_delta_pip(builder).getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def _make_kafka_df(spark, ticks: list[dict]):
    """Wrap tick dicts as a mock Kafka DataFrame (with `value` column)."""
    from pyspark.sql import functions as F
    rows = [{"value": json.dumps(t).encode()} for t in ticks]
    return spark.createDataFrame(rows)


SAMPLE_TICKS = [
    {
        "trade_id": "abc-1", "symbol": "AAPL", "timestamp": "2024-01-15T10:00:01.000Z",
        "open": 185.0, "high": 186.0, "low": 184.5, "close": 185.5, "volume": 1000,
    },
    {
        "trade_id": "abc-2", "symbol": "AAPL", "timestamp": "2024-01-15T10:00:02.000Z",
        "open": 185.5, "high": 187.0, "low": 185.0, "close": 186.0, "volume": 2000,
    },
    {
        "trade_id": "abc-3", "symbol": "MSFT", "timestamp": "2024-01-15T10:00:03.000Z",
        "open": 375.0, "high": 377.0, "low": 374.0, "close": 376.0, "volume": 500,
    },
]


def test_parse_kafka_value_columns(spark):
    from streaming.transformations import parse_kafka_value
    df = _make_kafka_df(spark, SAMPLE_TICKS)
    parsed = parse_kafka_value(df)
    cols = set(parsed.columns)
    for expected in ("trade_id", "symbol", "event_time", "open", "high", "low", "close", "volume"):
        assert expected in cols, f"Column '{expected}' missing after parse"
    assert "timestamp" not in cols, "Raw 'timestamp' string should be dropped"


def test_enrich_adds_derived_columns(spark):
    from streaming.transformations import parse_kafka_value, enrich_stream
    df = _make_kafka_df(spark, SAMPLE_TICKS)
    enriched = enrich_stream(parse_kafka_value(df))
    cols = set(enriched.columns)
    for expected in ("price_range", "mid_price", "tick_return", "notional"):
        assert expected in cols, f"Derived column '{expected}' missing"


def test_price_range_values(spark):
    from streaming.transformations import parse_kafka_value, enrich_stream
    df = _make_kafka_df(spark, SAMPLE_TICKS)
    rows = enrich_stream(parse_kafka_value(df)).collect()
    for row in rows:
        assert abs(row["price_range"] - (row["high"] - row["low"])) < 1e-3


def test_notional_values(spark):
    from streaming.transformations import parse_kafka_value, enrich_stream
    df = _make_kafka_df(spark, SAMPLE_TICKS)
    rows = enrich_stream(parse_kafka_value(df)).collect()
    for row in rows:
        expected_notional = round(row["close"] * row["volume"], 2)
        assert abs(row["notional"] - expected_notional) < 0.01


def test_row_count_preserved(spark):
    from streaming.transformations import parse_kafka_value, enrich_stream
    df = _make_kafka_df(spark, SAMPLE_TICKS)
    assert enrich_stream(parse_kafka_value(df)).count() == len(SAMPLE_TICKS)

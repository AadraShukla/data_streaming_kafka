"""PySpark schema definitions for the stock tick pipeline."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Schema for raw JSON messages arriving from Kafka
TICK_SCHEMA = StructType([
    StructField("trade_id",  StringType(),    nullable=False),
    StructField("symbol",    StringType(),    nullable=False),
    StructField("timestamp", StringType(),    nullable=False),  # parsed to TimestampType below
    StructField("open",      DoubleType(),    nullable=False),
    StructField("high",      DoubleType(),    nullable=False),
    StructField("low",       DoubleType(),    nullable=False),
    StructField("close",     DoubleType(),    nullable=False),
    StructField("volume",    IntegerType(),   nullable=False),
])

# Schema of the enriched (parsed) stream written to Delta raw table
TICK_ENRICHED_SCHEMA = StructType([
    StructField("trade_id",       StringType(),    nullable=False),
    StructField("symbol",         StringType(),    nullable=False),
    StructField("event_time",     TimestampType(), nullable=False),
    StructField("open",           DoubleType(),    nullable=False),
    StructField("high",           DoubleType(),    nullable=False),
    StructField("low",            DoubleType(),    nullable=False),
    StructField("close",          DoubleType(),    nullable=False),
    StructField("volume",         IntegerType(),   nullable=False),
    StructField("ingest_time",    TimestampType(), nullable=False),
])

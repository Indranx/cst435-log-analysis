"""
Regex -> DataFrame parser for NASA access logs.

Invariants (see refs/pyspark.md):
- The `host` column is NEVER emitted. The regex captures it only so the line
  anchors correctly; it is not selected.
- Malformed lines (no regex match, unparseable status) are dropped silently,
  never raised — NASA logs contain truncated/odd lines.
- DataFrame API only, built-in column functions only (no Python UDFs), so
  Catalyst can optimize and executors never need to import this module.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .schema import LOG_PATTERN, PARSED_COLUMNS, TIMESTAMP_FORMAT


def parse_logs(spark: SparkSession, input_path: str) -> DataFrame:
    raw = spark.read.text(input_path)  # single column: `value`

    parsed = raw.select(
        F.regexp_extract("value", LOG_PATTERN, 2).alias("ts_raw"),
        F.regexp_extract("value", LOG_PATTERN, 3).alias("request"),
        F.regexp_extract("value", LOG_PATTERN, 4).alias("status_raw"),
        F.regexp_extract("value", LOG_PATTERN, 5).alias("bytes_raw"),
    )

    # regexp_extract returns "" on no match -> status_raw == "" marks a bad line.
    parsed = parsed.filter(F.col("status_raw") != "")

    result = parsed.select(
        F.to_timestamp("ts_raw", TIMESTAMP_FORMAT).alias("timestamp"),
        F.regexp_extract("request", r"^(\S+)", 1).alias("method"),
        F.regexp_extract("request", r"^\S+\s+(\S+)", 1).alias("url"),
        F.regexp_extract("request", r"^\S+\s+\S+\s+(\S+)$", 1).alias("protocol"),
        F.col("status_raw").cast("int").alias("status"),
        # "-" means no body -> 0 bytes.
        F.when(F.col("bytes_raw") == "-", F.lit(0))
        .otherwise(F.col("bytes_raw").cast("long"))
        .alias("bytes"),
    )

    # Drop rows whose timestamp failed to parse (null) — malformed entries.
    return result.filter(F.col("timestamp").isNotNull()).select(*PARSED_COLUMNS)

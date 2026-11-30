"""
Analysis: request volume per hour.

    spark-submit traffic_over_time.py --input <path> --output <dir> --job-id <id>

Writes Parquet to <output>/traffic_over_time/<job-id>/ with columns
(hour, count), ordered by hour. Hours are in the Spark session time zone
(UTC in the container); the log's own -0400 offset is applied when parsing.

Note: the 2x/4x/8x datasets replicate the 1995 logs, so their timestamps
repeat. On those sizes the per-hour counts scale linearly - a benchmark
workload, not a real multi-year time series (refs/pyspark.md).
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from dependencies.runner import run  # noqa: E402


def transform(df: DataFrame) -> DataFrame:
    return (
        df.select(F.date_trunc("hour", "timestamp").alias("hour"))
        .groupBy("hour").count()
        .orderBy("hour")
    )


if __name__ == "__main__":
    sys.exit(run("traffic_over_time", transform))

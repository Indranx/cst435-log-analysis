"""
Analysis: bytes transferred per HTTP status code.

    spark-submit data_transfer.py --input <path> --output <dir> --job-id <id>

Writes Parquet to <output>/data_transfer/<job-id>/ with columns
(status, requests, total_bytes, avg_bytes), ordered by status.
A "-" bytes field is parsed as 0 (refs/pyspark.md), so it counts as a
request but adds no bytes.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from dependencies.runner import run  # noqa: E402


def transform(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("status")
        .agg(
            F.count(F.lit(1)).alias("requests"),
            F.sum("bytes").alias("total_bytes"),
            F.avg("bytes").alias("avg_bytes"),
        )
        .orderBy("status")
    )


if __name__ == "__main__":
    sys.exit(run("data_transfer", transform))
